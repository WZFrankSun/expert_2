import json
import logging
from pathlib import Path
from dataclasses import astuple, dataclass
from datetime import UTC, datetime

import pymysql

from . import approval
from .approval import REOPENED
from .control_store import SubmissionGuard
from .contract import PricingTask, Target, ToolResult
from .db.pool import Pool
from .db.tx import Tx, retry_on_deadlock, tx


_ACTIVE = {"PRECHECK", "SUBMITTING", "SUBMITTED", "UNKNOWN"}
_LOG = logging.getLogger(__name__)
_DUPLICATE_KEY = 1062
# executions 含生成列 active_guard，INSERT 必须写出列名。
_EXEC_COLUMNS = ("client_id, request_id, fingerprint, shop, shop_code, seller_sku, marketplace, marketplace_id, "
                 "status, result, occupied, retry_precheck, updated_at, submission_t0")


@dataclass(frozen=True)
class ExecutionRecord:
    """一条共享执行记录的解码快照。"""
    client_id: str
    request_id: str
    fingerprint: str
    target: Target
    status: str
    result: ToolResult
    retry_precheck: bool
    submission_t0: float | None = None


@dataclass(frozen=True)
class SubmissionReceipt:
    """一次正式提交得到的结果，以及用于 P3 计时的业务事件时刻。"""
    result: ToolResult
    event_at: float | None
    known_not_submitted: bool = False


@dataclass(frozen=True)
class Claim:
    """幂等领取请求的结果类型及可复用的已有记录。"""
    kind: str
    record: ExecutionRecord | None = None


def _record(row) -> ExecutionRecord:
    """把 executions 表行解码为不可变执行记录。"""
    return ExecutionRecord(
        row["client_id"], row["request_id"], row["fingerprint"],
        Target(row["shop"], row["shop_code"], row["seller_sku"],
               row["marketplace"], row["marketplace_id"]),
        row["status"], json.loads(row["result"]), bool(row["retry_precheck"]), row["submission_t0"],
    )


def _readable(row, task: str) -> bool:
    """执行记录和任务内容都能解码，工作流才可能继续推进这条任务。"""
    try:
        _record(row).result["data"]
        return PricingTask(**json.loads(task)).request_id == row["request_id"]
    except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
        return False


class RequestConflict(ValueError):
    """一个已存在且有效的请求标识属于其他调用方或请求参数。"""


class InvalidStoredRequest(RuntimeError):
    """存储证据不足以确认时，不得向 Broker 确认消费该消息。"""


def check_request(db: Tx, client_id: str, request_id: str, fingerprint: str) -> None:
    """在写锁保护下同时核对执行记录和任务表，避免同一请求编号跨入口冲突。"""
    stored = None
    for table, field in (("executions", "fingerprint"), ("pricing_tasks", "task")):
        rows = db.execute(f"SELECT client_id, {field} FROM {table} WHERE request_id = %s", (request_id,))
        for owner, value in rows:
            if table == "pricing_tasks":
                try:
                    task = PricingTask(**json.loads(value))
                    _, _, value = task.normalized()
                except (TypeError, ValueError, RecursionError):
                    raise InvalidStoredRequest("Unreadable stored task") from None
                if task.request_id != request_id:
                    raise InvalidStoredRequest("Inconsistent stored request identity")
            if not isinstance(value, str) or not value or not owner:
                raise InvalidStoredRequest("Missing stored request identity")
            if stored is not None and stored != (owner, value):
                raise InvalidStoredRequest("Conflicting stored request identities")
            stored = (owner, value)
    if stored is not None and stored != (client_id, fingerprint):
        raise RequestConflict("请求编号已用于其他调用方或调价任务参数")


def request_conflict(db: Tx, client_id: str, request_id: str, fingerprint: str) -> bool:
    """保守判断请求编号是否冲突；存储异常也按冲突处理。"""
    try:
        check_request(db, client_id, request_id, fingerprint)
    except (RequestConflict, InvalidStoredRequest):
        return True
    return False


class ExecutionStore:
    """共享执行记录的 MySQL 适配层：负责幂等领取、标的占用、审批证据和启动恢复。

    表结构由 db/migrations 脚本创建；同一商品最多一个在途占用由 active_target 唯一索引保证。
    """

    def __init__(self, pool: Pool, local_dir: Path):
        self.pool = pool
        # 本机工作目录：回查互斥文件；未配置 WORKFLOW_STATE_DIR 时也存放试用故障日志。
        self.local_dir = Path(local_dir)

    @staticmethod
    def _find(db: Tx, client_id: str, request_id: str, *, lock: bool = False):
        """按主键查询单条执行记录行；lock=True 时加行锁，用于读后写。"""
        return db.execute(
            "SELECT * FROM executions WHERE client_id = %s AND request_id = %s" + (" FOR UPDATE" if lock else ""),
            (client_id, request_id),
        ).fetchone()

    @staticmethod
    def _audit(db, client_id, request_id, status, result, when):
        """写入一条执行状态变化审计事件。"""
        db.execute(
            "INSERT INTO execution_events (client_id, request_id, status, result, event_at) "
            "VALUES (%s, %s, %s, %s, %s)",
            (client_id, request_id, status, result, when),
        )

    def get(self, client_id: str, request_id: str) -> ExecutionRecord | None:
        """读取单条执行记录。"""
        with tx(self.pool) as db:
            row = self._find(db, client_id, request_id)
            return _record(row) if row is not None else None

    def claim(
        self, client_id: str, request_id: str, fingerprint: str, target: Target, initial: ToolResult,
        *, guard: SubmissionGuard | None = None,
    ) -> Claim:
        """正式调价前的幂等领取：校验编号归属、审批、标的占用和暂停控制。

        同一请求编号的跨入口写入由事务内的命名锁串行化；同商品唯一占用由 active_target 与
        pending_approval_target 唯一索引兜底，冲突即视为已被他人占用。死锁时整体重读重做（尚未提交）。
        """
        try:
            return retry_on_deadlock(lambda: self._claim(client_id, request_id, fingerprint, target, initial, guard))
        except pymysql.err.IntegrityError as exc:
            if exc.args[0] != _DUPLICATE_KEY:
                raise
            return Claim("busy")

    def _claim(self, client_id, request_id, fingerprint, target, initial, guard) -> Claim:
        when = datetime.now(UTC).isoformat()
        payload = json.dumps(initial, ensure_ascii=False)
        with tx(self.pool, request_lock=request_id) as db:
            if request_conflict(db, client_id, request_id, fingerprint):
                return Claim("conflict")
            row = self._find(db, client_id, request_id, lock=True)
            record = _record(row) if row is not None else None
            if record and not record.retry_precheck:
                return Claim("replay", record)
            # 即使执行记录缺失，也检查工作流中已持久化的结论。
            task = db.execute(
                "SELECT outcome FROM pricing_tasks WHERE client_id = %s AND request_id = %s",
                (client_id, request_id),
            ).fetchone()
            outcome = json.loads(task["outcome"]) if task else None
            if outcome and outcome.get("status") == "CANCELLED":
                return Claim("cancelled")
            if record and outcome and outcome.get("status") == "FAILED":
                failure = {**record.result, "code": outcome["code"], "message": outcome["message"]}
                if not self.close_precheck(db, client_id, request_id, fingerprint, target, failure):
                    raise RuntimeError("Cannot close inconsistent precheck")
                return Claim("replay", _record(self._find(db, client_id, request_id)))
            if guard is not None and not guard.allows(db, client_id, request_id):
                return Claim("deferred")
            active = db.execute(
                "SELECT 1 FROM executions WHERE shop_code = %s AND seller_sku = %s "
                "AND marketplace_id = %s AND occupied = 1",
                (target.shop_code, target.seller_sku, target.marketplace_id),
            ).fetchone()
            if active is not None:
                return Claim("busy")
            approval_id = initial["data"].get("approval_id")
            owner = (client_id, request_id)
            decision = approval.check_approval(db, target, approval_id, fingerprint, owner)
            if decision == "BUSY":
                return Claim("busy")
            if decision != "ALLOW":
                return Claim("approval_" + decision.lower())
            if row is None:
                approval.register(db, target, approval_id, fingerprint, owner, when)
                db.execute(
                    f"INSERT INTO executions ({_EXEC_COLUMNS}) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'PRECHECK', %s, 1, 0, %s, NULL)",
                    (client_id, request_id, fingerprint, *astuple(target), payload, when),
                )
            else:
                db.execute(
                    "UPDATE executions SET result = %s, occupied = 1, retry_precheck = 0, updated_at = %s "
                    "WHERE client_id = %s AND request_id = %s",
                    (payload, when, client_id, request_id),
                )
            self._audit(db, client_id, request_id, "PRECHECK", payload, when)
            return Claim("claimed", _record(self._find(db, client_id, request_id)))

    def listing_hold(self, target: Target, now: float, window: float) -> str | None:
        """为排队的同商品任务判断当前占用者的处置方式。

        ACTIVE：占用者仍由自动流程推进到终态，排队任务可以继续等待。
        LOCKED：占用者只能人工释放，排队任务不能无限等待。
        None：查询期间占用已被释放。
        """
        with tx(self.pool) as db:
            rows = db.execute("""
                SELECT * FROM executions
                WHERE shop_code=%s AND seller_sku=%s AND marketplace_id=%s AND (occupied=1 OR retry_precheck=1)
            """, (target.shop_code, target.seller_sku, target.marketplace_id)).fetchall()
            hold = None
            for row in rows:
                owner = row["client_id"], row["request_id"]
                task = db.execute(
                    "SELECT task, outcome FROM pricing_tasks WHERE client_id=%s AND request_id=%s", owner,
                ).fetchone()
                if task is not None:
                    # 任务尚无结论，工作流仍会推进该占用者；内容损坏的不会再推进，只能人工处理。
                    active = task["outcome"] == "null" and _readable(row, task["task"])
                else:
                    # 直接 MCP 调用没有后台驱动，只能依赖在途请求本身和调用方的回查窗口。
                    t0 = row["submission_t0"]
                    active = (row["status"] == "SUBMITTING" or (row["status"] == "PRECHECK" and row["occupied"])
                              or (row["status"] in {"SUBMITTED", "UNKNOWN"} and t0 is not None and now < t0 + window))
                if not active:
                    return "LOCKED"
                hold = "ACTIVE"
            return hold

    @staticmethod
    def cancellation_status(db: Tx, client_id: str, task: PricingTask) -> str:
        """在写锁保护下，只允许取消未真正开始的等待任务，或能证明仍处于预查的任务。"""
        _, target, fingerprint = task.normalized()
        owner = client_id, task.request_id
        if request_conflict(db, *owner, fingerprint) or not task.approval_id.strip():
            return "UNVERIFIED"
        row = ExecutionStore._find(db, *owner, lock=True)
        ledger = db.execute("SELECT * FROM approval_executions WHERE client_id=%s AND request_id=%s", owner).fetchone()
        history = db.execute("""
            SELECT count(*), COALESCE(SUM(status<>'PRECHECK'), 0)
            FROM execution_events WHERE client_id=%s AND request_id=%s AND id > COALESCE((
                SELECT max(id) FROM execution_events WHERE client_id=%s AND request_id=%s AND status=%s), 0)
        """, (*owner, *owner, REOPENED)).fetchone()
        if row is None:
            return "WAITING" if not ledger and not history[0] else "UNVERIFIED"
        if row["status"] != "PRECHECK":
            return row["status"] if row["status"] in _ACTIVE | {"FAILED", "REJECTED", "CONFIRMED", "NO_CHANGE"} else "UNVERIFIED"
        record = _record(row)
        data = record.result["data"]
        if (not ledger or record.target != target or record.submission_t0 is not None
                or not history[0] or history[1] or row["occupied"] + row["retry_precheck"] != 1
                or data.get("execution_status") != "PRECHECK" or data.get("request_id") != task.request_id
                or data.get("amazon_submission_id") or data.get("submitted_at")
                or ledger["stage"] != "PRECHECK" or ledger["consumption"] != "LOCKED" or ledger["pending"] != 1
                or ledger["evidence"] not in {"CLAIM", "RETRY"} or ledger["fingerprint"] != fingerprint
                or ledger["approval_id"] != task.approval_id or ledger["shop_code"] != target.shop_code
                or ledger["marketplace_id"] != target.marketplace_id or ledger["seller_sku"] != target.seller_sku):
            return "UNVERIFIED"
        return "PRECHECK_RETRY" if record.retry_precheck else "PRECHECK"

    @staticmethod
    def cancel_precheck(db: Tx, client_id: str, task: PricingTask, outcome: dict) -> None:
        """即使两个入口都还没发起 GET，也持久化可重放的取消结果。"""
        _, target, fingerprint = task.normalized()
        owner = client_id, task.request_id
        row = ExecutionStore._find(db, *owner)
        data = _record(row).result["data"] if row else {}
        for key in ("old_price", "currency"):
            outcome[key] = data.get(key)
        result = {
            "ok": False, "retryable": False, "code": outcome["code"], "message": outcome["message"],
            "data": {**data, "request_id": task.request_id, "approval_id": task.approval_id,
                     "operator_id": task.operator_id, "shop": task.shop, "seller_sku": task.seller_sku,
                     "marketplace": task.marketplace, "new_price": task.new_price, "execution_status": "CANCELLED"},
        }
        payload = json.dumps(result, ensure_ascii=False)
        when = outcome["cancelled_at"]
        if row is None:
            db.execute(f"INSERT INTO executions ({_EXEC_COLUMNS}) "
                       "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'CANCELLED', %s, 0, 0, %s, NULL)",
                       (*owner, fingerprint, *astuple(target), payload, when))
            approval.register(db, target, task.approval_id, fingerprint, owner, when, claimed=False)
        else:
            changed = db.execute("""
                UPDATE executions SET status='CANCELLED', result=%s, occupied=0, retry_precheck=0, updated_at=%s
                WHERE client_id=%s AND request_id=%s AND status='PRECHECK' AND submission_t0 IS NULL
            """, (payload, when, *owner))
            if changed.rowcount != 1:
                raise RuntimeError("Precheck changed during cancellation")
            approval.record_evidence(db, *owner, "NOT_SENT", "PRECHECK_CANCELLED")
        ExecutionStore._audit(db, *owner, "CANCELLED", payload, when)

    @staticmethod
    def reopen(db: Tx, client_id: str, request_id: str, version: int) -> None:
        """清除确定没有提交过的上一次执行，供原编号重新执行；经过保留在 execution_events 中。

        version 为重新执行后的任务版本。记录与“没有提交”不符时抛出异常，由调用方整体回滚。
        """
        owner = client_id, request_id
        removed = db.execute("""
            DELETE FROM executions WHERE client_id=%s AND request_id=%s AND status IN ('CANCELLED','FAILED')
              AND submission_t0 IS NULL AND occupied=0 AND retry_precheck=0
        """, owner).rowcount
        removed += db.execute("""
            DELETE FROM approval_executions WHERE client_id=%s AND request_id=%s
              AND stage='NOT_SENT' AND consumption='AVAILABLE' AND pending=0
              AND evidence IN ('PRECHECK_CANCELLED','PRECHECK_EXHAUSTED','NEVER_CLAIMED')
        """, owner).rowcount
        if removed != 2:
            raise InvalidStoredRequest("Previous execution cannot be reopened")
        ExecutionStore._audit(db, *owner, REOPENED, json.dumps({"version": version}), datetime.now(UTC).isoformat())

    @staticmethod
    def close_precheck(
        db: Tx, client_id: str, request_id: str, fingerprint: str, target: Target, result: ToolResult,
        *, approval_id: str | None = None, close_ready: bool = False,
    ) -> bool:
        """只关闭尚未被领取的预查重试，并与工作流最终结论在同一事务中提交。

        原 SQLite 版用 ON CONFLICT DO UPDATE ... WHERE 一条语句完成“不存在则插入，存在且满足条件才更新”。
        MySQL 的 ON DUPLICATE KEY UPDATE 没有 WHERE，且 FOUND_ROWS 下无法区分“条件不满足”与“更新成功”，
        所以拆成：加锁读 -> 不存在则插入，存在则带条件更新，并以匹配行数判定。
        """
        if request_conflict(db, client_id, request_id, fingerprint):
            return False
        when = datetime.now(UTC).isoformat()
        failure = {**result, "retryable": False, "data": {**result["data"], "execution_status": "FAILED"}}
        payload = json.dumps(failure, ensure_ascii=False)
        # 等待中的任务可能在获得商品占用前就失败；保留其可重放失败结果，
        # 但不把审批绑定到一个从未真正领取成功的请求。
        existing = ExecutionStore._find(db, client_id, request_id, lock=True)
        never_claimed = existing is None
        changed = 0
        inserted = False
        if existing is None:
            try:
                changed = db.execute(
                    f"INSERT INTO executions ({_EXEC_COLUMNS}) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'FAILED', %s, 0, 0, %s, NULL)",
                    (client_id, request_id, fingerprint, *astuple(target), payload, when),
                ).rowcount
                inserted = True
            except pymysql.err.IntegrityError as exc:
                if exc.args[0] != _DUPLICATE_KEY:
                    raise
                # 并发写入者先提交了同一请求：按“已存在”继续走条件更新。
                never_claimed = False
        if not inserted:
            changed = db.execute("""
                UPDATE executions SET status = 'FAILED', result = %s, occupied = 0, retry_precheck = 0, updated_at = %s
                WHERE client_id = %s AND request_id = %s AND fingerprint = %s AND status = 'PRECHECK'
                    AND ((occupied = 0 AND retry_precheck = 1)
                         OR (%s AND occupied = 1 AND submission_t0 IS NULL))
            """, (payload, when, client_id, request_id, fingerprint, bool(close_ready))).rowcount
        if changed:
            if never_claimed and approval_id:
                approval.register(db, target, approval_id, fingerprint, (client_id, request_id), when, claimed=False)
            else:
                approval.record_evidence(db, client_id, request_id, "NOT_SENT", "PRECHECK_EXHAUSTED")
            ExecutionStore._audit(db, client_id, request_id, "FAILED", payload, when)
        return bool(changed)

    @staticmethod
    def release_unresolved(
        db: Tx, client_id: str, request_id: str, fingerprint: str, *, manual: bool = False,
    ) -> str:
        """结束未决提交对商品的占用。执行状态保持未核实，原审批保持已使用，不能再次提交。

        返回 RELEASED（本次释放）、FREE（没有可释放的占用）或 FINAL（已有真实结论，未改动，调用方应改用该结论）。
        自动收尾发生在截止时间或故障上限之后，远超提交超时，此时的 SUBMITTING 按提交结果不明处理；人工释放不接受 SUBMITTING。
        """
        row = ExecutionStore._find(db, client_id, request_id, lock=True)
        if row is None or row["fingerprint"] != fingerprint:
            return "FREE"
        if row["status"] not in _ACTIVE:
            return "FINAL"
        if row["status"] == "SUBMITTING" and not manual:
            record = _record(row)
            ExecutionStore._put(db, client_id, request_id, "SUBMITTING", "UNKNOWN", {
                "ok": False, "code": "PRICE_UPDATE_UNKNOWN", "message": "提交结果未确认", "retryable": False,
                "data": {**record.result["data"], "execution_status": "UNKNOWN"},
            }, False)
        owner, when = (client_id, request_id), datetime.now(UTC).isoformat()
        changed = db.execute("""
            UPDATE executions SET occupied=0, updated_at=%s
            WHERE client_id=%s AND request_id=%s AND occupied=1 AND retry_precheck=0
              AND status IN ('SUBMITTED','UNKNOWN')
        """, (when, *owner)).rowcount
        if not changed:
            return "FREE"
        ledger = db.execute("""
            UPDATE approval_executions SET pending=0, consumption='CONSUMED', updated_at=%s
            WHERE client_id=%s AND request_id=%s AND pending=1 AND (stage IN ('SENT','UNKNOWN') OR %s)
        """, (when, *owner, not manual)).rowcount
        if ledger != 1:
            if manual:
                raise RuntimeError("Approval history does not match the unresolved submission")
            # 不能因台账缺失让任务永远没有结论；台账异常会让该商品的后续审批转人工核实。
            _LOG.critical("自动释放商品时审批台账不一致 request_id=%r", request_id)
        return "RELEASED"

    @staticmethod
    def _put(db, client_id, request_id, expected_status, status, result, retry_precheck,
             known_not_submitted=False) -> bool:
        """仅在当前状态和占用条件匹配时更新执行状态，并同步审批证据和审计。"""
        when = datetime.now(UTC).isoformat()
        payload = json.dumps(result, ensure_ascii=False)
        changed = db.execute(
            "UPDATE executions SET status = %s, result = %s, occupied = %s, retry_precheck = %s, updated_at = %s "
            "WHERE client_id = %s AND request_id = %s AND status = %s AND occupied = 1",
            (status, payload, int(status in _ACTIVE and not retry_precheck), int(retry_precheck),
             when, client_id, request_id, expected_status),
        ).rowcount
        if changed:
            stage, evidence = approval.classify(expected_status, status, known_not_submitted)
            approval.record_evidence(db, client_id, request_id, stage, evidence)
            ExecutionStore._audit(db, client_id, request_id, status, payload, when)
        return bool(changed)

    def start_ready(self, client_id, task, guard):
        """在正式提交事务中再次校验预查仍有效，并消费预查标记转为 SUBMITTING。"""
        owner = client_id, task.request_id
        with tx(self.pool) as db:
            # 先锁任务行再校验：与取消互斥，校验通过后任务不会在本事务内被改动。
            epoch = db.execute("SELECT post_epoch FROM pricing_tasks WHERE client_id=%s AND request_id=%s FOR UPDATE",
                               owner).fetchone()[0]
            if epoch is None or not guard.allows(db, *owner):
                return None
            if self.cancellation_status(db, client_id, task) != "PRECHECK":
                raise approval.ApprovalReviewRequired("Missing precheck ownership")
            record = _record(self._find(db, *owner))
            db.execute("UPDATE pricing_tasks SET post_epoch=NULL WHERE client_id=%s AND request_id=%s", owner)
            if epoch != guard.epoch:
                self._put(db, *owner, "PRECHECK", "PRECHECK", record.result, True)
                return None
            preview = {**record.result, "data": {**record.result["data"], "execution_status": "SUBMITTING"}}
            if not self._put(db, *owner, "PRECHECK", "SUBMITTING", preview, False):
                raise RuntimeError("Precheck lost ownership")
            return preview

    def close_unsent(self, client_id: str, request_id: str, guard: SubmissionGuard | None = None) -> None:
        """结束“SUBMITTING 落库结果不确定、但确定没有发出 POST”的请求。

        加锁读会等待原事务真正结束：若 SUBMITTING 已生效，据实记为未发送的失败并归还审批与占用；
        若未生效则保持原状，由正常重试继续。原编号已重新执行时，当前记录属于新的一次，不能改动。
        """
        with tx(self.pool) as db:
            row = self._find(db, client_id, request_id, lock=True)
            if row is None or row["status"] != "SUBMITTING":
                return
            if guard is not None and self._reopened_after(db, client_id, request_id, guard):
                return
            result: ToolResult = {
                "ok": False, "code": "PRICE_UPDATE_FAILED", "message": "提交前数据库异常，已确认未发送改价请求",
                "retryable": False, "data": {**_record(row).result["data"], "execution_status": "FAILED"},
            }
            self._put(db, client_id, request_id, "SUBMITTING", "FAILED", result, False, True)

    def save_receipt(self, client_id: str, request_id: str, receipt: SubmissionReceipt) -> bool:
        """保存一次正式提交受理回执，校验状态与计时字段的一致性。"""
        data = receipt.result["data"]
        status = data["execution_status"]
        if data["request_id"] != request_id or status not in {"SUBMITTED", "UNKNOWN", "FAILED", "REJECTED"}:
            raise ValueError("Invalid submission receipt")
        if (status in {"SUBMITTED", "UNKNOWN"}) != (receipt.event_at is not None):
            raise ValueError("Invalid submission clock")
        return self.put_result(client_id, request_id, "SUBMITTING", status, receipt.result,
                               known_not_submitted=receipt.known_not_submitted, event_at=receipt.event_at)

    def put_result(
        self,
        client_id: str,
        request_id: str,
        expected_status: str,
        status: str,
        result: ToolResult,
        *,
        retry_precheck: bool = False,
        known_not_submitted: bool = False,
        event_at: float | None = None,
        ready_at: float | None = None,
        guard: SubmissionGuard | None = None,
    ) -> bool:
        """在事务内按条件写入执行结果，并可同时更新任务调度字段和提交时刻。"""
        with tx(self.pool) as db:
            if guard is not None and not guard.allows(db, client_id, request_id):
                # 丢弃过期预查产生的任何结果（包括终态）：保留原审批，释放占用，
                # 但不消耗重试次数。原编号已重新执行时，占用属于新的一次，不能释放。
                row = self._find(db, client_id, request_id, lock=True)
                if row and row["status"] == "PRECHECK" and not self._reopened_after(db, client_id, request_id, guard):
                    self._put(db, client_id, request_id, "PRECHECK", "PRECHECK", _record(row).result, True)
                    self._discard_staged(db, client_id, request_id)
                return False
            saved = self._put(db, client_id, request_id, expected_status, status, result, retry_precheck,
                              known_not_submitted)
            if saved and retry_precheck:
                self._discard_staged(db, client_id, request_id)
            if saved and ready_at is not None:
                # 价格快照保存在 executions.result 中；这里只释放任务步骤，不释放商品占用。
                db.execute("""UPDATE pricing_tasks SET post_epoch=%s, ready_at=%s, fault_version=0, claim_token=NULL,
                              version=version+1, next_attempt_at=%s WHERE client_id=%s AND request_id=%s""",
                           (guard.epoch, ready_at, ready_at, client_id, request_id))
            if saved and event_at is not None:
                db.execute("""UPDATE executions SET submission_t0=%s
                              WHERE client_id=%s AND request_id=%s AND submission_t0 IS NULL""",
                           (event_at, client_id, request_id))
                db.execute("""UPDATE pricing_tasks SET submission_t0=%s
                              WHERE client_id=%s AND request_id=%s AND submission_t0 IS NULL""",
                           (event_at, client_id, request_id))
            return saved

    @staticmethod
    def _discard_staged(db: Tx, client_id: str, request_id: str) -> None:
        """释放占用时作废已暂存的预查，否则任务会带着旧标记进入提交并被判为证据不足。"""
        db.execute("UPDATE pricing_tasks SET post_epoch=NULL "
                   "WHERE client_id=%s AND request_id=%s AND post_epoch IS NOT NULL", (client_id, request_id))

    @staticmethod
    def _reopened_after(db: Tx, client_id: str, request_id: str, guard: SubmissionGuard) -> bool:
        """调用方领取任务之后，原编号是否又重新执行过。"""
        return db.execute("""
            SELECT 1 FROM execution_events WHERE client_id=%s AND request_id=%s AND status=%s
              AND CAST(result->>'$.version' AS SIGNED) > %s LIMIT 1
        """, (client_id, request_id, REOPENED, guard.version)).fetchone() is not None

    def recover_on_start(self) -> None:
        """启动恢复：把中断的 SUBMITTING 转为 UNKNOWN 等待回查，并清理失效租约。

        必须在持有实例锁之后调用；在单个事务内完成，COMMIT 不确定时由调用方重新执行（本方法幂等）。
        """
        with tx(self.pool) as db:
            rows = db.execute(
                "SELECT * FROM executions WHERE occupied = 1 AND status IN ('PRECHECK', 'SUBMITTING') FOR UPDATE",
            ).fetchall()
            for row in rows:
                record = _record(row)
                was_submitting = record.status == "SUBMITTING"
                status = "UNKNOWN" if was_submitting else "PRECHECK"
                result: ToolResult = {
                    "ok": False,
                    "code": "PRICE_UPDATE_UNKNOWN" if was_submitting else "UPSTREAM_READ_FAILED",
                    "message": "服务重启前的提交结果待核对" if was_submitting else "预查中断，可沿用请求编号重试",
                    "retryable": not was_submitting,
                    "data": {**record.result["data"], "execution_status": status},
                }
                self._put(db, record.client_id, record.request_id, record.status, status, result, not was_submitting)
                if was_submitting:
                    # 旧版本后台可能在 P2 尚未返回时就启动了 P3 计时，这里清掉这类误建的截止时间。
                    db.execute("""
                        UPDATE pricing_tasks SET verification_deadline=NULL
                        WHERE client_id=%s AND request_id=%s AND delivery_status='NOT_READY'
                          AND verification_attempts=0 AND verification_deadline IS NOT NULL
                    """, (record.client_id, record.request_id))
            # 只有持有服务锁的启动恢复才能回收被中断的任务步骤；
            # 上面对执行记录的处理会保留提交结果不明任务的占用。
            db.execute("UPDATE pricing_tasks SET post_epoch=NULL WHERE post_epoch IS NOT NULL")
            db.execute("""UPDATE pricing_tasks SET claim_token=NULL, version=version+1
                          WHERE claim_token IS NOT NULL""")
