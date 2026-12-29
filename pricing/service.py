import re
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal
from threading import Lock
from time import time

from integrations.sp_http import SpHttpClient, SubmissionResponse, UpstreamError

from .contract import (
    MAX_APPROVAL_ID, Target, TargetError, ToolResult, format_money, normalize_issues, parse_amount,
    request_fingerprint, resolve_target,
)
from .control_store import SubmissionGuard
from .rate_limit import RateLimits
from .faults import classify
from .db.errors import CommitUncertain, DB_ERRORS, PoolClosed, is_transient
from .verification import verification_guard
from .listing import ListingSnapshot, listing_data, read_listing
from .log_fields import log_upstream
from .store import ExecutionRecord, ExecutionStore, SubmissionReceipt
from .upstream_codes import precheck_failure, submit_verdict


# 直接调用（MCP 或人工操作）等待共享 GET/POST 额度许可的最长时间（秒）。
MANUAL_QUOTA_WAIT = 10.0
# 各币种允许的小数位数，用于校验目标价精度；JPY 无小数。
_MINOR_UNITS = dict.fromkeys(("EUR", "GBP", "PLN", "SEK", "TRY", "USD", "CAD", "MXN"), 2) | {"JPY": 0}
# 执行状态到对外业务码和提示语的映射。
_OUTCOMES = {
    "CANCELLED": ("CANCELLED_BEFORE_SUBMISSION", "提交前已取消"),
    "VALIDATED": ("PRICE_UPDATE_VALIDATED", "试运行校验通过"),
    "NO_CHANGE": ("PRICE_ALREADY_AT_TARGET", "当前价已等于目标价"),
    "PRECHECK": ("PRICE_UPDATE_IN_PROGRESS", "正在查询改价前价格"),
    "SUBMITTING": ("PRICE_UPDATE_IN_PROGRESS", "正在提交改价"),
    "SUBMITTED": ("PRICE_UPDATE_SUBMITTED", "已受理，等待回查"),
    "UNKNOWN": ("PRICE_UPDATE_UNKNOWN", "提交结果未知，请用原请求编号回查"),
    "CONFIRMED": ("PRICE_UPDATE_CONFIRMED", "已回查确认目标价"),
    "REJECTED": ("PRICE_UPDATE_REJECTED", "改价请求被拒绝"),
    "FAILED": ("PRICE_UPDATE_FAILED", "改价执行失败"),
}


@dataclass(frozen=True)
class ClientAccess:
    """调用方权限：客户端标识、读写开关以及允许的店铺和站点白名单。"""

    client_id: str
    can_read: bool
    can_write: bool
    allowed_shops: frozenset[str]
    allowed_marketplaces: frozenset[str]


def tool_result(
    code: str,
    message: str,
    *,
    ok: bool = False,
    retryable: bool = False,
    data: dict[str, object] | None = None,
) -> ToolResult:
    """构造统一的工具返回结构，包含业务码、提示、可重试标记和附加数据。"""
    return {"ok": ok, "code": code, "message": message, "retryable": retryable, "data": data or {}}


def _execution(status: str, data: dict[str, object], error: ToolResult | None = None) -> ToolResult:
    """把执行状态包装为对外结果，并附上 execution_status。"""
    code, message = _OUTCOMES[status]
    result = error or tool_result(code, message, ok=status not in {"CANCELLED", "UNKNOWN", "REJECTED", "FAILED"})
    return {**result, "data": {**data, **result["data"], "execution_status": status}}


def _is_identifier(value: object, max_len: int | None = None) -> bool:
    """校验非空字符串形式的标识符。"""
    return isinstance(value, str) and bool(value.strip()) and (max_len is None or len(value) <= max_len)


def authorized_target(access: ClientAccess, shop: str, sku: str, marketplace: str, *, write: bool) -> Target:
    """校验调用方读写权限及店铺、站点白名单后解析目标标的。"""
    if not (access.can_write if write else access.can_read):
        raise TargetError("FORBIDDEN", "调用方没有该操作权限")
    target = resolve_target(shop, sku, marketplace)
    if target.shop not in access.allowed_shops or target.marketplace not in access.allowed_marketplaces:
        raise TargetError("FORBIDDEN", "店铺或站点超出调用方授权范围")
    return target


def _trace(stage: str, error: UpstreamError, request_id: str | None = None) -> dict[str, object]:
    """记录一次刊登接口错误的阶段和原因，返回值并入结果 data，由工作流写入任务事件。"""
    trace = {"stage": stage, "http_status": error.http_status, "server_code": error.server_code,
             "message": error.server_msg or str(error)}
    log_upstream(request_id, trace)
    return {"upstream_error": trace}


def _read_error(error: UpstreamError) -> ToolResult:
    """把上游读取异常映射为对外错误码，并判断是否可重试。HTTP 200 时先看刊登平台的业务错误码。"""
    status = error.http_status
    known = precheck_failure(error.server_code, error.server_msg) if status == 200 else None
    code, message, retryable = known or (*{
        401: ("UPSTREAM_AUTH_FAILED", "刊登服务鉴权失败"),
        403: ("UPSTREAM_FORBIDDEN", "刊登服务拒绝当前权限"),
        429: ("UPSTREAM_RATE_LIMITED", "刊登服务暂时限流"),
    }.get(status, ("UPSTREAM_READ_FAILED", "暂时无法读取刊登报价")), status is None or status == 429 or status >= 500)
    return tool_result(
        code, message, retryable=retryable,
        data={"upstream_http_status": status, **({"retry_at": error.retry_at} if error.retry_at is not None else {})}
        if status is not None else {},
    )


def _usable_quote(snapshot: ListingSnapshot) -> ToolResult | None:
    """检查报价解析是否同时得到有效价格和币种，缺失时返回错误结果。"""
    if snapshot.price is None or snapshot.currency is None:
        return tool_result("PRICE_NOT_AVAILABLE", "无法读取目标站点的 B2C 价格和币种", data=listing_data(snapshot))
    return None


def _target_data(target: Target, request_id: str, approval_id: str, operator_id: str, price: Decimal) -> dict:
    """构造执行结果的基础数据字段。"""
    return {
        "request_id": request_id, "approval_id": approval_id, "operator_id": operator_id,
        "shop": target.shop, "seller_sku": target.seller_sku, "marketplace": target.marketplace,
        "old_price": None, "new_price": format_money(price), "currency": None, "product_type": None,
        "amazon_submission_id": None, "submitted_at": None,
    }


def is_price_rejection(issue: dict, submission: object) -> bool:
    """判断一条报价错误是否明确归属于本次提交且与价格字段相关。"""
    return bool(submission) and issue.get("severity") == "ERROR" and issue.get("submissionId") == submission and any(
        {"our_price", "purchasable_offer"}.intersection(re.split(r"[./\[\]]+", name))
        for name in issue.get("attributeNames", [])
    )


class PricingService:
    """单条调价业务核心：P1 预查、P2 提交、P3 回查和幂等执行记录，供所有入口共用。"""

    def __init__(self, http: SpHttpClient, store: ExecutionStore, *, clock=time):
        """注入刊登 HTTP 客户端与执行记录存储；限速器和故障控制器由外部装配。"""
        self._clock = clock
        self.limits: RateLimits | None = None
        self.backoff = 2.0
        self.faults = None
        self._receipt_lock = Lock()
        self.http = http
        self.store = store
        self._release_lock = Lock()
        self._pending_releases: dict[tuple[str, str], ToolResult] = {}
        self._pending_receipts: dict[tuple[str, str], SubmissionReceipt] = {}
        # SUBMITTING 落库结果不确定、且本进程确定没有发出 POST 的请求；带上领取凭据以区分是第几次执行。
        self._unsent: set[tuple[str, str, SubmissionGuard | None]] = set()

    def _release_interrupted(self, client_id: str, request_id: str, result: ToolResult,
                             guard: SubmissionGuard | None = None) -> None:
        """把中断的预查写回可重试状态并记录待释放结果，防止误释放新持有者的占用。"""
        # 必须在领取锁内调用：记录待写结果后把仍处于 PRECHECK 的执行写回可重试状态，
        # 防止迟到的清理误释放已经换了新持有者的 P1 占用。
        key = (client_id, request_id)
        self._pending_releases[key] = result
        self.store.put_result(client_id, request_id, "PRECHECK", "PRECHECK", result, retry_precheck=True, guard=guard)
        self._pending_releases.pop(key)

    def flush_receipt(self, client_id: str, request_id: str) -> None:
        """重放因落库失败而暂存的提交回执，只执行带条件的数据库写入。"""
        # 受理回执写库失败时执行仍处于 SUBMITTING 占用状态；这里只重放带前置状态条件的
        # 条件更新。若进程丢失，由启动恢复把中断的 SUBMITTING 转为 UNKNOWN 后回查。
        key = (client_id, request_id)
        with self._receipt_lock:
            for mark in [mark for mark in self._unsent if mark[:2] == key]:
                # 持锁处理，保证同编号的新提交只能在旧的不确定状态了结之后开始。
                self.store.close_unsent(*mark)
                self._unsent.discard(mark)
            pending = self._pending_receipts.get(key)
        if pending is not None:
            self.store.save_receipt(client_id, request_id, pending)
            with self._receipt_lock:
                if self._pending_receipts.get(key) is pending:
                    self._pending_receipts.pop(key)

    def report(self, domain, outcome, permit):
        """把一次接口域调用结果上报给故障控制器；探针请求会带 probe 标记。"""
        if self.faults:
            self.faults.observe(domain, outcome, self._clock(), probe=getattr(permit, "probe", False))

    # 最内层的调用方
    def _read(self, target, *, timeout=None, permit=None):
        """读取 Listing 报价；未传入 permit 时先获取共享 GET 额度许可。"""
        if permit is None and self.limits is not None:
            permit = self.limits.manual_permit("GET", timeout=MANUAL_QUOTA_WAIT)
            if permit is None:
                # 仅是本地额度等待超时，并非上游结果，因此不计入上游限流和故障统计。
                raise UpstreamError("等待刊登读取额度超时", http_status=429)
        try:
            client = permit.bind(self.http) if permit else self.http
            snapshot = read_listing(client, target, timeout=timeout)
            self.report("GET", "SUCCESS", permit)
            return snapshot
        except UpstreamError as error:
            self.report("GET", classify(error.http_status, error.timed_out), permit)
            self._throttle("GET", error)
            raise
        finally:
            if permit:
                permit.release()

    def _throttle(self, channel, error):
        """收到 429 时按 Retry-After 或默认退避推迟该通道的下一次请求。"""
        if error.http_status == 429 and self.limits is not None:
            delay = error.retry_at - self._clock() if error.retry_at is not None else self.backoff
            self.limits.defer(channel, max(0, delay))

    def get_price(
        self, access: ClientAccess, *, shop: str, seller_sku: str, marketplace: str,
        request_id: str | None = None,
    ) -> ToolResult:
        """读取当前 B2C 报价；传入 request_id 时改为按原请求编号执行一次 P3 回查。"""
        try:
            target = authorized_target(access, shop, seller_sku, marketplace, write=False)
        except TargetError as error:
            return tool_result(error.code, str(error))
        if request_id is not None:
            if not _is_identifier(request_id, 128):
                return tool_result("INVALID_ARGUMENT", "请求编号无效")
            with verification_guard(self.store.local_dir, request_id) as guard:
                if guard is None:
                    return tool_result("VERIFICATION_BUSY", "该任务正在回查", retryable=True)
                return self._verify(access.client_id, request_id, target)
        try:
            snapshot = self._read(target)
        except UpstreamError as error:
            _trace("QUERY", error)
            return _read_error(error)
        return _usable_quote(snapshot) or tool_result(
            "PRICE_QUERY_SUCCESS", "已读取当前报价", ok=True, data=listing_data(snapshot),
        )

    @staticmethod
    def check_update(
        access: ClientAccess, *, shop: str, seller_sku: str, marketplace: str,
        request_id: str, approval_id: str, operator_id: str, new_price: str,
        expected_current_price: str | None = None, reason: str | None = None, dry_run: bool = True,
    ) -> ToolResult | tuple[Target, Decimal, Decimal | None]:
        """校验授权、审批信息和金额，不访问数据库和刊登接口。通过时返回标的、目标价和现价快照，否则返回错误结果。"""
        try:
            target = authorized_target(access, shop, seller_sku, marketplace, write=True)
            if not (_is_identifier(approval_id) and _is_identifier(operator_id)):
                return tool_result("APPROVAL_REQUIRED", "缺少运营确认记录或操作人")
            if len(approval_id) > MAX_APPROVAL_ID:
                return tool_result("INVALID_ARGUMENT", f"审批编号超过 {MAX_APPROVAL_ID} 个字符")
            if not _is_identifier(request_id, 128) or type(dry_run) is not bool:
                return tool_result("INVALID_ARGUMENT", "请求编号或试运行标记无效")
            price = parse_amount(new_price)
            expected = parse_amount(expected_current_price) if expected_current_price is not None else None
        except TargetError as error:
            return tool_result(error.code, str(error))
        except ValueError as error:
            return tool_result("INVALID_ARGUMENT", str(error))
        return target, price, expected

    def update_price(
        self, access: ClientAccess, *, shop: str, seller_sku: str, marketplace: str,
        request_id: str, approval_id: str, operator_id: str, new_price: str,
        expected_current_price: str | None = None, reason: str | None = None, dry_run: bool = True,
        guard: SubmissionGuard | None = None, permit=None,
    ) -> ToolResult:
        """运营确认后的单条改价入口；默认试运行，正式提交前执行幂等领取和审批校验。"""
        checked = self.check_update(
            access, shop=shop, seller_sku=seller_sku, marketplace=marketplace, request_id=request_id,
            approval_id=approval_id, operator_id=operator_id, new_price=new_price,
            expected_current_price=expected_current_price, reason=reason, dry_run=dry_run,
        )
        if isinstance(checked, dict):
            return checked
        target, price, expected = checked
        data = _target_data(target, request_id, approval_id, operator_id, price)
        if reason is not None:
            data["reason"] = reason
        if not dry_run:
            fingerprint = request_fingerprint(target, approval_id, operator_id, price, expected, reason)
            interrupted = _execution("PRECHECK", data, tool_result("UPSTREAM_READ_FAILED", "预查中断", retryable=True))
            with self._release_lock:
                self.flush_receipt(access.client_id, request_id)
                pending = self._pending_releases.get((access.client_id, request_id))
                if pending is not None:
                    self._release_interrupted(access.client_id, request_id, pending)
                try:
                    claim = self.store.claim(
                        access.client_id, request_id, fingerprint, target, _execution("PRECHECK", data), guard=guard,
                    )
                except CommitUncertain:
                    # 占用可能已经生效却没有持有者：登记为待释放，下次同编号调用先恢复为可重试预查。
                    self._pending_releases[access.client_id, request_id] = interrupted
                    raise
            if claim.kind == "cancelled":
                return _execution("CANCELLED", data)
            if claim.kind == "deferred":
                return tool_result("SUBMISSION_DEFERRED", "等待重新预查")
            if claim.kind == "conflict":
                return tool_result("REQUEST_ID_CONFLICT", "请求编号已被占用或请求参数不一致")
            if claim.kind == "busy":
                return tool_result("LISTING_BUSY", "该标的已有在途调价", retryable=True)
            if claim.kind == "approval_review":
                return tool_result("APPROVAL_REVIEW", "审批执行证据不足，请人工核实")
            if claim.kind in {"approval_conflict", "approval_consumed"}:
                message = "审批已用于提交改价" if claim.kind == "approval_consumed" else "业务参数与原审批不一致"
                return _execution("REJECTED", data, tool_result(claim.kind.upper(), message))
            if claim.kind == "replay" and claim.record is not None:
                if claim.record.status == "SUBMITTING":
                    self.flush_receipt(access.client_id, request_id)
                    return self._receipt(access.client_id, request_id)
                return claim.record.result

        post = status = None
        try:
            status, preview = self._precheck(target, price, expected, data, dry_run, permit)
            if dry_run:
                return preview
            if status == "SUBMITTING" and guard is not None and permit is not None:
                staged = _execution("PRECHECK", preview["data"])
                saved = self.store.put_result(
                    access.client_id, request_id, "PRECHECK", "PRECHECK", staged,
                    guard=guard, ready_at=self._clock(),
                )
                return tool_result("POST_PENDING" if saved else "SUBMISSION_DEFERRED", "等待重新调度")
            if status == "SUBMITTING" and self.limits is not None:
                post = self.limits.manual_permit("POST", timeout=MANUAL_QUOTA_WAIT)
                if post is None:
                    # 拿不到 POST 额度时保持可重试的预查状态；没有额度绝不写入 SUBMITTING。
                    status, preview = "PRECHECK", _execution("PRECHECK", preview["data"], tool_result(
                        "UPSTREAM_RATE_LIMITED", "刊登服务暂时限流", retryable=True))
            saved = self.store.put_result(
                access.client_id, request_id, "PRECHECK", status, preview,
                retry_precheck=status == "PRECHECK", guard=guard,
            )
        except Exception as exc:
            if post:
                post.release()
            # 只有 P1 持有者才能释放中断的预查；带条件的状态写入不会回滚已经提交的
            # SUBMITTING 状态转换（即已发出的提交不能被误判为未提交）。
            if not dry_run:
                with self._release_lock:
                    if status == "SUBMITTING" and isinstance(exc, CommitUncertain):
                        self._mark_unsent(access.client_id, request_id, guard)
                    self._release_interrupted(access.client_id, request_id, interrupted, guard)
            raise
        if not saved:
            if post:
                post.release()
            if guard is not None:
                return tool_result("SUBMISSION_DEFERRED", "等待重新预查")
            return self._receipt(access.client_id, request_id)
        if status != "SUBMITTING":
            return preview
        return self._send(access, request_id, target, price, preview, post)

    def submit_ready(self, access, task, guard, permit):
        """对已保存预查快照的任务执行正式提交，先再次校验预查所有权。"""
        target = authorized_target(access, task.shop, task.seller_sku, task.marketplace, write=True)
        price = parse_amount(task.new_price)
        self.flush_receipt(access.client_id, task.request_id)
        try:
            preview = self.store.start_ready(access.client_id, task, guard)
        except CommitUncertain:
            # 未确认 SUBMITTING 已落库就绝不提交；先登记“确定未发送”，下次处理时据实了结。
            self._mark_unsent(access.client_id, task.request_id, guard)
            raise
        if preview is None:
            return tool_result("SUBMISSION_DEFERRED", "等待重新预查")
        return self._send(access, task.request_id, target, price, preview, permit)

    def _mark_unsent(self, client_id: str, request_id: str, guard: SubmissionGuard | None) -> None:
        with self._receipt_lock:
            self._unsent.add((client_id, request_id, guard))

    def _send(self, access, request_id, target, price, preview, permit):
        """执行一次 P2 提交，并把受理回执（含异常时的 UNKNOWN）持久化后返回。"""
        if self.store.pool.closed:
            # 已失去单活实例锁或正在退出：不再发出改价，由接管实例把 SUBMITTING 转为 UNKNOWN 后回查。
            if permit:
                permit.release()
            raise PoolClosed("服务正在停止，未发送改价请求")
        try:
            client = permit.bind(self.http) if permit else self.http
            receipt = self._submit(client, target, price, preview["data"], permit)
        except Exception:
            detected = self._clock()
            receipt = SubmissionReceipt(_execution("UNKNOWN", preview["data"]), detected)
            with self._receipt_lock:
                self._pending_receipts[access.client_id, request_id] = receipt
            self.flush_receipt(access.client_id, request_id)
            raise
        finally:
            if permit:
                permit.release()
        with self._receipt_lock:
            self._pending_receipts[access.client_id, request_id] = receipt
        try:
            self.flush_receipt(access.client_id, request_id)
        except DB_ERRORS as exc:
            if not is_transient(exc):
                raise
            self.flush_receipt(access.client_id, request_id)
        return self._receipt(access.client_id, request_id)

    def _precheck(self, target, price, expected, data, dry_run, permit=None) -> tuple[str, ToolResult]:
        """P1 预查：读取现价和币种，校验精度、现价快照，并决定试运行、无需改价或进入提交。"""
        try:
            snapshot = self._read(target, permit=permit)
        except UpstreamError as error:
            issue = _read_error(error)
            status = "PRECHECK" if issue["retryable"] else "FAILED"
            return status, _execution(status, {**data, **_trace("PRECHECK", error, data["request_id"])}, issue)
        data = {**data, **listing_data(snapshot),
                "old_price": format_money(snapshot.price) if snapshot.price is not None else None}
        if missing := _usable_quote(snapshot):
            return "REJECTED", _execution("REJECTED", data, missing)
        units = _MINOR_UNITS.get(snapshot.currency)
        if units is None or len(format_money(price).partition(".")[2]) > units:
            error = tool_result("INVALID_ARGUMENT", "目标金额超出报价币种精度或币种暂未支持")
            return "REJECTED", _execution("REJECTED", data, error)
        # 正式改价时目标已达到就算成功：重新发起的请求可能仍带着上次生效前的现价。
        if expected is not None and snapshot.price != expected and (dry_run or snapshot.price != price):
            error = tool_result("PRICE_CHANGED_SINCE_APPROVAL", "现价已变化，请重新确认")
            return "REJECTED", _execution("REJECTED", data, error)
        status = "VALIDATED" if dry_run else "NO_CHANGE" if snapshot.price == price else "SUBMITTING"
        return status, _execution(status, data)

    def _submit(self, client, target, price, data, permit) -> SubmissionReceipt:
        """只有明确证据确认没有提交时，才允许审批被再次使用；结果不明一律交给回查。"""
        try:
            response = client.modify_price(target, price)
            received = response.received_at if isinstance(response, SubmissionResponse) else self._clock()
        except UpstreamError as error:
            self.report("POST", classify(error.http_status, error.timed_out), permit)
            self._throttle("POST", error)
            detected = error.detected_at if error.detected_at is not None else self._clock()
            verdict = submit_verdict(error)
            data = {**data, **_trace("SUBMIT", error, data["request_id"])}
            if verdict != "REJECTED":
                data = {**data, "upstream_http_status": error.http_status}
                if verdict == "NOT_SENT":
                    issue = {**_read_error(error), "retryable": False} if error.http_status in (200, 401) else None
                    return SubmissionReceipt(_execution("FAILED", data, issue), None, True)
                submission_id = (error.data or {}).get("submissionId")
                if _is_identifier(submission_id):
                    data["amazon_submission_id"] = submission_id  # 供回查时把报价错误归因到本次提交
                return SubmissionReceipt(_execution("UNKNOWN", data), detected)
            response, rejected = error.data, True
        else:
            rejected = response.get("status") == "INVALID"
            accepted = response.get("status") == "ACCEPTED" and _is_identifier(response.get("submissionId"))
            self.report("POST", "SUCCESS" if accepted else "ITEM", permit)
        issues = normalize_issues(response.get("issues"))
        data = {**data, "submission_issues": list(issues)}
        if rejected:
            return SubmissionReceipt(_execution("REJECTED", data), None)
        submission_id = response.get("submissionId")
        if response.get("status") == "ACCEPTED" and _is_identifier(submission_id):
            data.update(amazon_submission_id=submission_id, submitted_at=datetime.fromtimestamp(received, UTC).isoformat())
            return SubmissionReceipt(_execution("SUBMITTED", data), received)
        return SubmissionReceipt(_execution("UNKNOWN", data), self._clock())

    def _receipt(self, client_id: str, request_id: str) -> ToolResult:
        """读取已保存的执行回执；不存在时返回 REQUEST_NOT_FOUND。"""
        record = self.store.get(client_id, request_id)
        if record is None:
            return tool_result("REQUEST_NOT_FOUND", "没有找到该请求")
        return record.result

    def _verify(self, client_id: str, request_id: str, target: Target) -> ToolResult:
        """按原请求编号主动回查一次，只对未决的 SUBMITTED/UNKNOWN 状态执行读价。"""
        self.flush_receipt(client_id, request_id)
        record = self.store.get(client_id, request_id)
        if record is None:
            return tool_result("REQUEST_NOT_FOUND", "没有找到该请求")
        if record.target != target:
            return tool_result("REQUEST_ID_CONFLICT", "回查标的与原请求不符")
        if record.status not in {"UNKNOWN", "SUBMITTED"}:
            return {**record.result, "ok": True}
        result = self.observe(record)
        if not result["ok"]:
            return result
        status = result["data"]["execution_status"]
        if not self.store.put_result(client_id, request_id, record.status, status, result):
            saved = self._receipt(client_id, request_id)
            if saved["data"].get("execution_status") == record.status:  # 商品已释放：结论不变，只带回本次读到的现价
                saved = _execution(record.status, result["data"])
            return {**saved, "ok": True}
        return result

    def observe(self, record: ExecutionRecord, timeout: float | None = None, *, permit=None) -> ToolResult:
        """执行一次 P3 观测读价，并根据金额、币种和可归因错误判定是否生效。"""
        try:
            snapshot = self._read(record.target, timeout=timeout, permit=permit)
        except UpstreamError as error:
            trace = _trace("VERIFY", error, record.result["data"].get("request_id"))
            return _execution(record.status, {**record.result["data"], **trace}, _read_error(error))
        status = self._verified_status(record, snapshot)
        observed = listing_data(snapshot)
        data = {**record.result["data"], **observed, "currency": record.result["data"]["currency"]}
        data.pop("upstream_error", None)  # 已成功读价，不再带着上一次的错误
        if observed["currency"] != data["currency"]:
            data["observed_currency"] = observed["currency"]
        else:
            data.pop("observed_currency", None)
        return {**_execution(status, data), "ok": True}

    @staticmethod
    def _verified_status(record: ExecutionRecord, snapshot: ListingSnapshot) -> str:
        """计算回查后的状态：可归因的报价错误判拒，仅金额和币种同时命中目标价才确认生效。"""
        data = record.result["data"]
        submission = data.get("amazon_submission_id")
        if any(is_price_rejection(issue, submission) for issue in snapshot.issues):
            return "REJECTED"
        if snapshot.price is not None and snapshot.currency is not None and snapshot.currency == data.get("currency"):
            if snapshot.price == Decimal(data["new_price"]):
                return "CONFIRMED"
        return record.status
