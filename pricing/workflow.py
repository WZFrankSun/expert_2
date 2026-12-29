import logging
from collections.abc import Callable
from contextlib import contextmanager, suppress
from dataclasses import asdict, dataclass, replace
from math import isfinite
from threading import Lock
from pathlib import Path
from .faults import classify
from time import time

from anyio import CancelScope, sleep, to_thread

from integrations.result_http import DeliveryAttempt, ResultHttpClient

from .approval import ApprovalReviewRequired
from .contract import TargetError, ToolResult
from .dispatch import Dispatcher
from .control_store import ControlStore, SubmissionGuard
from .log_fields import log_delivery, log_late_success, log_outcome
from .outcomes import READ_FAILURES, SUCCEEDED, SYSTEM, to_callback, to_reply
from .service import ClientAccess, PricingService, authorized_target, is_price_rejection, tool_result
from .store import InvalidStoredRequest, RequestConflict
from .db.errors import DB_ERRORS, CommitUncertain, fault_name, is_outage, is_transient
from .verification import (
    catch_up_step, effective_deadline, final_check_lead, next_check, verification_due, verification_guard,
)
from .workflow_store import WorkLease, InvalidTask, PricingTask, TaskState, WorkflowStore

# 后台调价工作流：常驻循环，负责把已入队任务推进到最终结果并回传。
# 这里不实现 HTTP 调用细节，而是通过 PricingService 复用 P1/P2/P3 业务规则。

# 已到终态、不再需要回查或提交的执行状态。
_FINAL = {"NO_CHANGE", "CONFIRMED", "REJECTED", "FAILED"}
# 已提交但尚未确认结果，需要进入 P3 回查窗口的状态。
_AWAITING_VERIFICATION = {"SUBMITTED", "UNKNOWN"}
# 队列为空或任务需等待其他持有者时的轮询间隔（秒）。
_IDLE_INTERVAL = 0.25
# 任务异常时的有限退避间隔（秒），耗尽后转入隔离。
_FAULT_DELAYS = (2.0, 5.0, 10.0)
# 定期尝试恢复因可恢复的数据库故障而隔离的任务，间隔 30 秒。
_RECOVERY_INTERVAL = 30.0
# 同商品被其他任务占有时，排队任务再次检查占用的等待秒数。
_LISTING_WAIT = 2.0
# 正式改价由后台完成，没有启用后台就不接收。
NOT_READY = tool_result("SERVICE_NOT_READY", "调价服务未启用后台处理，未接收该请求")
# 任务来源：MCP 任务有调用方在等结果，Kafka 任务没有。
MCP = "MCP"
UNSENT = "规定时间内未能提交，没有改价，请重新发起"
LISTING_IN_USE = "同商品上一次改价仍在处理，本次没有改价，请稍后重新发起"
_LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class WorkflowPolicy:
    """后台调度策略配置，所有间隔单位为秒，默认值可由环境变量覆盖。"""

    # P3 回查节点间隔（最后一个间隔重复使用）和总窗口。
    verification_delays: tuple[float, ...] = (5.0, 5.0, 10.0, 10.0, 10.0, 60.0)
    verification_timeout: float = 900.0
    # MCP 正式改价从收到请求起最多等待多久，到期没有结论就返回失败。
    reply_timeout: float = 50.0
    # 预查/提交可重试失败的退避间隔。
    submission_retry_delays: tuple[float, ...] = (2.0, 5.0, 10.0)
    # 结果回传失败的重试间隔。
    delivery_retry_delays: tuple[float, ...] = (2.0, 5.0, 10.0)

    # 工作线程数以及 GET/POST/结果回传的独立限速。
    concurrency: int = 10
    get_rps: int = 5
    post_rps: int = 2
    result_rps: int = 5
    # 分域熔断阈值与恢复参数。
    fault_5xx_threshold: int = 5
    fault_timeout_threshold: int = 5
    fault_probe_interval: float = 30
    fault_recovery_successes: int = 2
    fault_max_pause: float = 1800
    # 持久卷目录、卷标识和环境来源标识。
    state_dir: Path | None = None
    volume_id: str | None = None
    source_id: str | None = None

    def __post_init__(self) -> None:
        """构造时严格校验各项阈值和间隔。"""
        # 配置在构造时严格校验，避免非法阈值进入运行期导致调度异常。
        if any(type(n) is not int or n < 1 for n in (
                self.fault_5xx_threshold, self.fault_timeout_threshold, self.fault_recovery_successes)):
            raise ValueError("Invalid fault thresholds")
        if any(not isfinite(n) or n <= 0 for n in (self.fault_probe_interval, self.fault_max_pause)):
            raise ValueError("Fault intervals must be finite and positive")
        if type(self.concurrency) is not int or not 1 <= self.concurrency <= 20:
            raise ValueError("WORKFLOW_CONCURRENCY must be an integer from 1 to 20")
        if any(type(n) is not int or n < 1 for n in (self.get_rps, self.post_rps, self.result_rps)):
            raise ValueError("Request rates must be positive integers")
        if not isfinite(self.verification_timeout) or self.verification_timeout <= 0:
            raise ValueError("verification_timeout must be positive and finite")
        if not isfinite(self.reply_timeout) or self.reply_timeout <= 0:
            raise ValueError("reply_timeout must be positive and finite")
        delays = self.verification_delays + self.submission_retry_delays + self.delivery_retry_delays
        if not self.verification_delays or any(not isfinite(delay) or delay < 0 for delay in delays):
            raise ValueError("Retry delays must be finite and non-negative, with at least one verification delay")
        if self.verification_delays[-1] <= 0:
            raise ValueError("The last verification delay repeats until the deadline and must be positive")

    def verification_delay(self, attempts: int) -> float:
        """取第 attempts 次回查对应的等待间隔，超出配置长度时沿用最后一个间隔。"""
        return self.verification_delays[min(attempts, len(self.verification_delays) - 1)]


def _status(result: ToolResult) -> str:
    """从工具结果中安全读取执行状态。"""
    value = result["data"].get("execution_status")
    return value if isinstance(value, str) else ""


def _observation(data: dict[str, object]) -> dict[str, object] | None:
    """从一次实际读价结果中提取可回传给平台的报价观察值。"""
    if data.get("current_price") is None or data.get("observed_at") is None:
        return None
    return {
        "actual_price": data["current_price"],
        "actual_currency": data.get("observed_currency", data.get("currency")),
        "checked_at": data["observed_at"],
    }


def _outcome(state: TaskState, result: ToolResult, status: str) -> dict[str, object]:
    """按任务、执行结果和最近一次报价拼出结论内容。"""
    task, data = state.task, result["data"]
    return {
        "request_id": task.request_id,
        "shop": data.get("shop", task.shop),
        "seller_sku": data.get("seller_sku", task.seller_sku),
        "marketplace": data.get("marketplace", task.marketplace),
        "old_price": data.get("old_price"),
        "target_price": data.get("new_price", task.new_price),
        "currency": data.get("currency"),
        "actual_price": None,
        "actual_currency": None,
        "checked_at": None,
        "amazon_submission_id": data.get("amazon_submission_id"),
        "status": status,
        "code": result["code"],
        "message": result["message"],
        **(state.observation or {}),
    }


class WorkflowStopped(RuntimeError):
    """后台已停止处理任务，暂不接收新请求；服务恢复后沿用原请求编号重试即可。"""


class PricingWorkflow:
    """已入队调价任务的调度状态机：负责提交、P3 回查、结果落库与 HTTP 回传。"""

    def __init__(
        self,
        service: PricingService,
        access: ClientAccess,
        result_client: ResultHttpClient | None = None,
        *,
        policy: WorkflowPolicy = WorkflowPolicy(),
        clock: Callable[[], float] = time,
    ):
        """注入共享业务服务、调用方权限、可选回传客户端和调度策略。"""
        self.service = service
        self.access = access
        self.store = WorkflowStore(service.store.pool, clock=clock)
        self._result_client = result_client
        self._policy = policy
        self._clock = clock
        self._worker_lock = Lock()
        self._pending_fault: tuple[str, float, str, bool, int, str | None] | None = None
        self._recovery_due = 0.0
        self._overdue_extended = False
        self._stopped = False
        self._alerted: set[str] = set()
        self._waiting: set[str] = set()  # 正有调用方等待结果的请求编号
        self._unsettled: set[str] = set()  # 没能给出答复的请求编号，领取任务前先处理
        self._started = clock()  # 早于此刻的 MCP 请求由上一个进程接收，已没有调用方在等
        self._pending_deliveries: dict[str, tuple[int, DeliveryAttempt]] = {}
        self._errors = 0
        self._progress: float | None = None
        self._heartbeat_due = 0.0

    def enqueue(self, task: PricingTask, *, source: str | None = None) -> TaskState:
        """按调用方身份把一条已确认任务幂等入队；同编号同参数重投复用已有任务。"""
        if not isinstance(task.request_id, str) or not task.request_id.strip() or len(task.request_id) > 128:
            raise ValueError("请求编号无效")
        return self.store.enqueue(self.access.client_id, task, self._clock(), source=source)

    @property
    def reply_timeout(self) -> float:
        return self._policy.reply_timeout

    @property
    def stopped(self) -> bool:
        return self._stopped

    def accept(self, arguments: dict[str, object]) -> ToolResult | TaskState:
        """接收一条正式改价：校验后写入后台任务并返回该任务，不符合要求时返回错误结果。

        写入结果不确定或后台已停止时抛出异常，调用方可沿用原编号重试。
        """
        checked = self.service.check_update(self.access, **arguments)
        if isinstance(checked, dict):
            return checked
        faults = getattr(self.store, "faults", None)  # 后台启动后才有
        if self._stopped or faults is not None and faults.unsafe:
            raise WorkflowStopped("后台已停止，暂不接收新请求")
        task = PricingTask(**{key: value for key, value in arguments.items() if key != "dry_run"})
        try:
            state = self.enqueue(task, source=MCP)
            if state.newly_enqueued:
                self._unsettled.discard(task.request_id)  # 重新执行后不再处理上一次留下的标记
            return state
        except (RequestConflict, InvalidStoredRequest):
            return tool_result("REQUEST_ID_CONFLICT", "请求编号已被占用或请求参数不一致")
        except CommitUncertain:
            if task.request_id not in self._waiting:
                self._unsettled.add(task.request_id)  # 任务可能已写入，但调用方得不到结果
            raise

    @contextmanager
    def waiting(self, request_id: str):
        """标记正有调用方等待该任务。没能给出答复就退出的，交给后台在下一次领取任务前处理。"""
        self._waiting.add(request_id)
        try:
            yield
        except BaseException:
            self._unsettled.add(request_id)
            raise
        finally:
            self._waiting.discard(request_id)

    def settle_reply(self, request_id: str) -> ToolResult | None:
        """等待到期：没提交的取消，已提交的记为已返回失败并继续回查。返回应答内容，任务不存在时返回 None。"""
        state = (self.cancel_unsent(request_id)
                 or self.store.reply_unconfirmed(self.access.client_id, request_id, self._clock()))
        if state is None:
            return None
        if state.outcome is not None:
            return to_reply(state.outcome)
        record = self.service.store.get(self.access.client_id, request_id)
        return to_reply(_outcome(state, {
            "code": "PRICE_VERIFICATION_TIMEOUT",
            "message": f"已提交改价，{self.reply_timeout:g} 秒内未确认生效，请稍后重新发起",
            "data": record.result["data"] if record is not None else {},
        }, "UNKNOWN"))

    def _settle_abandoned(self) -> None:
        """处理没能给出答复的请求：调用方会当作失败，因此还没提交的不能再改价。"""
        for request_id in list(self._unsettled):
            try:
                if self.store.source(self.access.client_id, request_id) == MCP:  # Kafka 任务没有调用方，照常执行
                    reply = self.settle_reply(request_id)
                    if reply is not None and reply["ok"]:
                        self._report_lost_success(request_id)
            except Exception as exc:
                if is_transient(exc):
                    raise  # 数据库恢复后先处理这些请求，再领取任务
                self._alert_once(request_id, fault_name(exc))
            self._unsettled.discard(request_id)

    def _report_lost_success(self, request_id: str) -> None:
        """调用方没有收到已保存的成功结论，会当作失败：同样记录提醒，每次执行只记一次。"""
        client_id = self.access.client_id
        if self.store.reply_lost(client_id, request_id, self._clock()):
            log_late_success(self.store.get(client_id, request_id).outcome)

    def answer_resend(self, state: TaskState) -> TaskState:
        """原编号仍在处理时再次收到请求，将答复失败：记下来以便之后生效时提醒。返回最新的任务。

        第一次请求多半已断线。Kafka 任务的结果另有回传，不记。
        """
        client_id, request_id = state.client_id, state.task.request_id
        if self.store.source(client_id, request_id) != MCP:
            return state
        return self.store.reply_unconfirmed(client_id, request_id, self._clock()) or state

    def conclusion(self, request_id: str, *, shop: str, seller_sku: str, marketplace: str) -> ToolResult | None:
        """按原请求编号读取已保存的最终结论，内容与回传报文一致，不访问刊登接口；没有该任务时返回 None。"""
        try:
            target = authorized_target(self.access, shop, seller_sku, marketplace, write=False)
        except TargetError as error:
            return tool_result(error.code, str(error))
        state = self.get(request_id)
        if state is None:
            return None
        if state.task.normalized()[1] != target:
            return tool_result("REQUEST_ID_CONFLICT", "查询标的与原请求不符")
        if state.outcome is None:
            return tool_result("RESULT_NOT_READY", "尚无最终结论", ok=True, data={"request_id": request_id})
        return tool_result(state.outcome["code"], state.outcome["message"], ok=True, data=to_callback(state.outcome))

    def cancel_unsent(self, request_id: str) -> TaskState | None:
        """取消还没提交的任务并返回带结论的任务；已进入提交阶段或无法证明没有提交时返回 None。

        取消和提交在数据库中互斥，返回取消结论后绝不会再改价。取消结果没有存下时抛出数据库异常。
        """
        client_id, message = self.access.client_id, UNSENT
        state = self.get(request_id)
        if state is None or state.outcome is not None:
            return state
        if self.service.store.get(client_id, request_id) is None:
            hold = self.service.store.listing_hold(state.task.normalized()[1], self._clock(),
                                                   self._policy.verification_timeout)
            if hold == "ACTIVE":
                message = LISTING_IN_USE
        control = ControlStore(self.store.pool, clock=self._clock)
        result = control.cancel_one(client_id, request_id, SYSTEM, "reply timeout", message)
        return self.get(request_id) if result["code"] in {"CANCELLED", "ALREADY_CANCELLED", "ALREADY_FINISHED"} else None

    def get(self, request_id: str) -> TaskState | None:
        """按当前调用方身份查询已入队任务状态。"""
        return self.store.get(self.access.client_id, request_id)

    async def run(self) -> None:
        """常驻运行入口：调用方必须已持有数据库服务锁，内部用 Dispatcher 有界调度。"""
        dispatcher = Dispatcher(self)
        self._stopped = False
        self._started = self._clock()  # 取得实例锁后才运行到这里，此前旧实例仍可能接收请求
        failures = 0
        try:
            while True:
                try:
                    processed = await to_thread.run_sync(self._poll, dispatcher)
                except Exception as exc:
                    if is_outage(exc):
                        dispatcher.faults.observe("DB", "DB_ERROR", self._clock())
                    if isinstance(exc, DB_ERRORS) and not is_transient(exc):
                        self._errors += 1
                        _LOG.critical("Database integrity uncertain; manual review required")
                        return
                    # 数据库可能连故障日志都写不进去；按异常类型有限重试，持续失败则等待或停止工作流。
                    failures += 1
                    self._errors += 1
                    _LOG.error("workflow storage failure count=%d error=%s", failures, type(exc).__name__)
                    if failures > len(_FAULT_DELAYS):
                        if is_transient(exc):
                            await sleep(_RECOVERY_INTERVAL)
                            continue
                        _LOG.critical("workflow suspended until service restart")
                        return
                    await sleep(self._policy.fault_probe_interval if is_outage(exc)
                                else _FAULT_DELAYS[failures - 1])
                    continue
                failures = 0
                if not processed:
                    due = dispatcher.faults.store.snapshot()["DB"]["next_probe"]
                    await sleep(max(_IDLE_INTERVAL, due - self._clock()) if due is not None else _IDLE_INTERVAL)
        finally:
            self._stopped = True
            with CancelScope(shield=True):
                try:
                    await to_thread.run_sync(dispatcher.close)
                    await to_thread.run_sync(self._heartbeat, "STOPPED")
                except Exception as exc:
                    _LOG.error("workflow stop heartbeat failed error=%s", type(exc).__name__)

    def _heartbeat(self, status: str) -> None:
        """写工作流健康心跳；空闲时约每 5 秒一次，供 admin health 判定是否存活。"""
        now = self._clock()
        self.store.heartbeat(self.access.client_id, now, status, self._progress, self._errors)
        self._heartbeat_due = now + 5.0

    def _poll(self, dispatcher=None) -> bool:
        """一次调度循环轮询；数据库故障时先探测恢复，再让 Dispatcher 领取可执行任务。"""
        if dispatcher is not None and not dispatcher.database_ready(self._clock()):
            return False
        if self._clock() >= self._heartbeat_due:
            self._heartbeat("RUNNING")
        if dispatcher is not None:
            return dispatcher.poll()
        worked = self.run_once()
        if worked:
            self._heartbeat("RUNNING")
        return worked

    def _maintain(self, now):
        """每次领取任务前的维护：释放丢失的领取、补写暂存故障、定期恢复或收尾被隔离的任务。"""
        self.store.release_lost_claims()
        if self._pending_fault is not None:
            self._flush_fault()
        started = self._overdue_extended
        if not started:
            self._unsettled.update(self.store.unanswered(self.access.client_id, self._started))
        self._settle_abandoned()
        timeout, step = self._policy.verification_timeout, catch_up_step(self._policy.get_rps)
        if not started:
            self.store.extend_overdue(self.access.client_id, now, timeout, step)
            self._overdue_extended = True
        if now >= self._recovery_due:
            if started:  # 刚启动时先尝试恢复，停机时间不能直接算作恢复失败
                self._conclude_isolated(now)
            self.store.resume_storage_faults(self.access.client_id, now, timeout, step)
            self._recovery_due = now + _RECOVERY_INTERVAL

    def _conclude_isolated(self, now: float) -> None:
        """不会再自动恢复的隔离任务直接给出结论并释放商品，单条失败不影响其他任务。"""
        states, broken = self.store.isolated(self.access.client_id, now, self._policy.fault_max_pause)
        for request_id in broken:
            self._alert_once(request_id, "InvalidTask")
        for state in states:
            try:
                if not self._conclude(state, *self._abandoned_result(state), abandoned=True):
                    self._alert_once(state.task.request_id, "StateChanged")
            except Exception as exc:
                if is_outage(exc) and is_transient(exc):
                    raise  # 数据库暂时不可用，恢复后再处理
                self._alert_once(state.task.request_id, fault_name(exc))

    def _abandoned_result(self, state: TaskState) -> tuple[ToolResult, str]:
        """隔离任务的结论：已有真实结论则采用，进入过提交阶段的按结果不明处理，其余为未提交。"""
        client_id, request_id = self.access.client_id, state.task.request_id
        with suppress(Exception):  # 尽量补存提交回执；数据库不可用时后面的读取会报错
            self.service.flush_receipt(client_id, request_id)
        record = self.service.store.get(client_id, request_id)
        if record is not None and record.status in _FINAL:
            return record.result, record.status
        submitted = (state.submission_t0 is not None or state.verification_deadline is not None
                     or record is not None and record.status != "PRECHECK")
        # retryable 只用于让 save 在同一事务中关闭预查，不代表还会重试。
        return {"ok": False, "code": "INTERNAL_ERROR", "message": "内部处理异常，请核对现价后再调价",
                "retryable": not submitted, "data": record.result["data"] if record else {"request_id": request_id},
                }, "UNKNOWN" if submitted else "FAILED"

    def _alert_once(self, request_id: str, error: str) -> None:
        if request_id not in self._alerted:
            self._alerted.add(request_id)
            _LOG.critical("isolated task needs manual review request=%r error=%s", request_id, error)

    def run_once(self) -> bool:
        """离线调用使用的同步单步执行；在线常驻循环走 Dispatcher。"""
        with self._worker_lock:
            self._maintain(self._clock())
            kind = "ANY" if self._result_client is not None else "BUSINESS"
            try:
                lease = self.store.claim_due(self.access.client_id, self._clock(), kind)
            except InvalidTask as exc:
                self._record_fault(exc.request_id, exc.__cause__ or exc, exc.version, None)
                return True
        if lease is None:
            return False
        try:
            self._execute(lease)
        except Exception as exc:
            with self._worker_lock:
                self._completed(lease, exc)
        else:
            with self._worker_lock:
                self._completed(lease, None)
        return True

    def _execute(self, lease, permit=None):
        """按任务所处阶段分发：已有结论则回传，有回查截止时间则回查，否则执行预查和提交。"""
        state = lease.state
        if state.outcome is not None:
            self._deliver(state, state.outcome, permit)
        elif state.verification_deadline is not None:
            self._verify(lease, state.verification_deadline, permit)
        else:
            self._submit(lease, permit)

    def _completed(self, lease, error):
        """任务线程结束后统一收尾：成功则更新进度，异常则写故障并按策略重试或隔离。"""
        if error is not None:
            self._record_fault(lease.state.task.request_id, error, lease.version, lease.token)
        else:
            self._errors = 0
            self._progress = self._clock()

    def _record_fault(self, request_id: str, exc: Exception, version: int, token: str | None) -> None:
        """记录任务异常，先暂存故障事实并立即尝试落库。"""
        self._errors += 1
        # 只有瞬时错误才允许有限重试，其余错误直接隔离等人工排查。
        transient = is_transient(exc) or isinstance(exc, (TimeoutError, ConnectionError))
        # 如果任务写库和故障日志都失败，则只重试日志，不再领取新任务；
        # 进程在此期间丢失时，由启动恢复兜底。
        self._pending_fault = request_id, self._clock(), fault_name(exc), transient, version, token
        self._flush_fault()

    def _flush_fault(self) -> None:
        """把暂存的故障事实写入工作流存储并更新任务下一次可执行时间或隔离状态。"""
        if self._pending_fault is None:
            return
        request_id, when, error, transient, version, token = self._pending_fault
        status = self.store.fault(
            self.access.client_id, request_id, when, error,
            _FAULT_DELAYS, transient=transient, version=version, token=token,
        )
        self._pending_fault = None
        _LOG.error("workflow task error request=%r status=%s error=%s", request_id, status, error)
        if self._errors == 3:
            _LOG.critical("workflow consecutive task errors count=%d", self._errors)

    def _submit(self, lease: WorkLease, permit=None) -> None:
        """推进任务的预查和正式提交，并根据结果决定进入回查、重试、终态或排队。"""
        state = lease.state
        guard = SubmissionGuard(lease.pause_epoch, lease.version, lease.token)
        if state.post_epoch is not None:
            result = self.service.submit_ready(self.access, state.task, guard, permit)
        else:
            result = self.service.update_price(self.access, **asdict(state.task), dry_run=False,
                                               guard=guard, permit=permit)
        if result["code"] == "POST_PENDING":
            return
        if result["code"] == "SUBMISSION_DEFERRED":
            self.store.save_claim(lease, state)
            return
        if result["code"] == "APPROVAL_REVIEW":
            raise ApprovalReviewRequired
        if result["code"] == "LISTING_BUSY":
            self._wait_for_listing(state, result)
            return
        status = _status(result)
        trace = result["data"].get("upstream_error")
        if status == "CANCELLED":
            # 取消事务已经写入最终结果并使当前租约失效，这里不再重复落库。
            return
        if status in _AWAITING_VERIFICATION:
            record = self.service.store.get(state.client_id, state.task.request_id)
            now, timeout = self._clock(), self._policy.verification_timeout
            # 重启丢失提交时刻时从现在起算，只影响回查时长，不会再次提交。
            t0 = record.submission_t0 if record is not None and record.submission_t0 is not None else now
            # 停机期间已到期的任务仍留出一次回查。
            deadline = max(effective_deadline(t0, state.paused_seconds, timeout), now + final_check_lead(timeout))
            first = max(t0 + self._policy.verification_delay(0), now)
            observed_at = result["data"].get("observed_at")
            self.store.save(replace(
                state, verification_deadline=deadline,
                precheck_observed_at=observed_at if isinstance(observed_at, str) else None,
                next_attempt_at=min(first, deadline - final_check_lead(timeout)),
            ), trace=trace)
            return
        if status in _FINAL:
            self._finish(state, result, status, trace)
            return

        if status == "SUBMITTING" or (status == "PRECHECK" and not result["retryable"]):
            # 其他持有者正在处理预查/提交；仅短暂等待，不消耗 P1 重试次数，也不启动 P3 回查窗口。
            self.store.save(replace(state, next_attempt_at=self._clock() + _IDLE_INTERVAL))
            return
        retry_delays = self._policy.submission_retry_delays
        if result["retryable"]:
            if state.submission_attempts < len(retry_delays):
                self.store.save(replace(
                    state, submission_attempts=state.submission_attempts + 1,
                    next_attempt_at=result["data"].get("retry_at", self._clock() + retry_delays[state.submission_attempts]),
                ), trace=trace)
                return
            self._finish(state, result, "FAILED", trace)
            return
        self._finish(state, result, "REJECTED")

    def _wait_for_listing(self, state: TaskState, result: ToolResult) -> None:
        """同商品已有在途调价时排队等待；若前一条只能人工释放，则直接失败并返回 LISTING_LOCKED。"""
        task, target, _ = state.task.normalized()
        now = self._clock()
        hold = self.service.store.listing_hold(target, now, self._policy.verification_timeout)
        if hold != "LOCKED":
            self.store.save(replace(state, next_attempt_at=now + _LISTING_WAIT))
            return
        data = {"request_id": task.request_id, "approval_id": task.approval_id, "operator_id": task.operator_id,
                "shop": task.shop, "seller_sku": task.seller_sku, "marketplace": task.marketplace,
                "new_price": task.new_price}
        # 故意标记 retryable：_finish 会在同一事务中关闭未真正领取的预查，
        # 这样同编号重放只会返回已报告失败，而不会再次发起提交。
        self._finish(state, {
            "ok": False, "retryable": True, "code": "LISTING_LOCKED",
            "message": "该商品存在待人工核实的调价，处理后请重新下发", "data": data,
        }, "FAILED")

    def _verify(self, lease: WorkLease, deadline: float, permit=None) -> None:
        """在跨进程回查锁保护下执行单次 P3 回查。"""
        state = lease.state
        with verification_guard(self.service.store.local_dir, state.task.request_id) as guard:
            self._verify_locked(lease, deadline, guard, permit)

    def _verify_locked(self, lease, deadline, guard, permit=None):
        """在已取得回查锁后执行一次 P3 回查，并持久化最近报价、回查次数与截止时间。"""
        state = lease.state
        task = state.task
        self.service.flush_receipt(self.access.client_id, task.request_id)
        record = self.service.store.get(self.access.client_id, task.request_id)
        if record is None:
            missing = {
                "ok": False, "code": "REQUEST_NOT_FOUND", "message": "没有找到原调价执行记录",
                "retryable": False, "data": {},
            }
            self._finish(state, missing, "UNKNOWN")
            return
        state = self._with_observation(state, record.result)
        if record.status in _FINAL:
            self._finish(state, record.result, record.status)
            return
        if self._clock() >= deadline:
            self._verification_timeout(state, record.result)
            return
        t0 = state.submission_t0
        if t0 is None:
            # 旧数据只沿用已有截止时间，绝不因此重新开始一个新的回查窗口。
            t0 = deadline - self._policy.verification_timeout - state.paused_seconds
        last = deadline - final_check_lead(self._policy.verification_timeout)
        planned = min(verification_due(t0, state.verification_attempts, state.paused_seconds, self._policy), last)
        if not state.resume_due and planned > self._clock():
            self.store.save(replace(state, next_attempt_at=planned))
            return
        if guard is None or record.status == "SUBMITTING":
            self.store.save(replace(state, next_attempt_at=min(self._clock() + _IDLE_INTERVAL, deadline)))
            return
        if not self.access.can_read or record.target != task.normalized()[1] or (
                task.shop not in self.access.allowed_shops or task.marketplace not in self.access.allowed_marketplaces):
            self._finish(state, {**record.result, "code": "FORBIDDEN", "message": "回查未授权"}, "UNKNOWN")
            return
        if not self.store.begin_verify(lease, self._clock()):
            if self._clock() >= deadline:
                self._verification_timeout(state, record.result)
            else:
                self.store.save(replace(state, next_attempt_at=self._clock()))
            return
        state = replace(state, verification_attempts=state.verification_attempts + 1)
        remaining = deadline - self._clock()
        if remaining <= 0:
            self._verification_timeout(state, record.result)
            return
        try:
            result = guard.read(lambda seconds: self.service.observe(record, seconds, permit=permit), remaining)
        except TimeoutError:
            self._verification_timeout(state, record.result)
            return
        # 只记录本次读价的错误；result 成功时 data 中不会再有旧错误。
        trace = None if result["ok"] else result["data"].get("upstream_error")
        if self._clock() >= deadline:
            self._verification_timeout(state, record.result, trace)
            return
        if result["ok"] and not self.store.save_observation(self.service.store, lease, record.status, result):
            if self._clock() >= deadline:
                self._verification_timeout(state, record.result)
            else:
                self.store.save(replace(state, next_attempt_at=self._clock()))
            return
        state = self._with_observation(state, result)
        status = _status(result)
        if status in _FINAL:
            self._finish(state, result, status)
        else:
            # 读价出错也继续排期，窗口内的单次异常不结束任务。
            now = self._clock()
            due = next_check(t0, state.verification_attempts, state.paused_seconds, self._policy, now, deadline)
            self.store.save(replace(state, next_attempt_at=min(max(due, result["data"].get("retry_at", now)), deadline)),
                            trace=trace)

    def _verification_timeout(
        self, state: TaskState, result: ToolResult, trace: dict[str, object] | None = None,
    ) -> None:
        """到截止时间仍无法确认时，以 UNKNOWN 结束并释放商品，不自动重新提交。"""
        self._finish(state, {
            **result, "code": "PRICE_VERIFICATION_TIMEOUT", "message": "规定时间内未确认目标价生效，请核对现价后再调价",
        }, "UNKNOWN", trace)

    @staticmethod
    def _with_observation(state: TaskState, result: ToolResult) -> TaskState:
        """若本次读到的报价不是预查时的那次，则用最新实际报价更新任务观察记录。"""
        data = result["data"]
        if data.get("observed_at") != state.precheck_observed_at:
            observation = _observation(data)
            if observation is not None:
                return replace(state, observation=observation)
        return state

    def _finish(
        self, state: TaskState, result: ToolResult, status: str, trace: dict[str, object] | None = None,
    ) -> None:
        """写入任务最终结论；没写成时稍后重新读取执行记录再决定。"""
        if not self._conclude(state, result, status, trace):
            # 执行记录已被抢先改变（并发领取或已有真实结论）；下一步读取它，而不是发布过期结论。
            self.store.save(replace(state, next_attempt_at=self._clock() + _IDLE_INTERVAL))

    def _conclude(
        self, state: TaskState, result: ToolResult, status: str, trace: dict[str, object] | None = None,
        *, abandoned: bool = False,
    ) -> bool:
        """生成并保存最终结论及待回传记录；结论、事件和释放占用在同一事务中完成。"""
        data = result["data"]
        observation = state.observation
        if status in {"CONFIRMED", "NO_CHANGE"} or (status == "REJECTED" and data.get("amazon_submission_id")):
            observation = _observation(data) or observation
        outcome = _outcome(replace(state, observation=observation), result, status)
        if status == "REJECTED":
            submission = data.get("amazon_submission_id")
            reasons = []
            for issue in data.get("issues" if submission else "submission_issues", []):
                if submission:
                    if not is_price_rejection(issue, submission):
                        continue
                elif issue.get("severity") not in (None, "ERROR"):
                    continue
                reason = {key: issue[key] for key in ("code", "message") if issue.get(key)}
                if reason:
                    reasons.append(reason)
            if reasons:
                outcome["rejection_reasons"] = reasons
        exhausted = result if status == "FAILED" and result["retryable"] else None
        # 最终结果和待回传记录在同一次事务中保存，避免只存了一半。
        enabled = self._result_client is not None
        if (exhausted is not None and result["code"] in READ_FAILURES
                and self.store.source(state.client_id, state.task.request_id) == MCP):
            # 查价连续失败，没有提交过：已当场返回失败，不再回传，平台可用原编号重新执行。
            outcome["rerun"], enabled = True, False
        finished = replace(
            state, observation=observation, outcome=outcome, delivery_status="PENDING" if enabled else "DISABLED",
            next_attempt_at=self._clock() if enabled else None,
        )
        saved = self.store.save(finished, exhausted=exhausted, event=(self._clock(), "OUTCOME", status, None),
                                release=status == "UNKNOWN", trace=trace, abandoned=abandoned)
        if saved:
            log_outcome(outcome)
            if status in SUCCEEDED:
                self._check_late(state, outcome)
        return saved

    def _check_late(self, state: TaskState, outcome: dict[str, object]) -> None:
        """改价成功但之前已返回失败时记录提醒；没查到只影响提醒，不影响任务。"""
        try:
            late = self.store.answered_failed(state.client_id, state.task.request_id)
        except DB_ERRORS as exc:
            _LOG.error("late success check failed request=%r error=%s", state.task.request_id, fault_name(exc))
            return
        if late:
            log_late_success(outcome)

    def _deliver(self, state: TaskState, outcome: dict[str, object], permit=None) -> None:
        """把已保存的最终结果回传给平台，仅重试回传，绝不再次改价。"""
        if self._result_client is None or state.delivery_status not in {"PENDING", "RESEND_PENDING"}:
            raise ValueError("Invalid pending delivery")
        manual = state.delivery_status == "RESEND_PENDING"
        # 若已拿到 HTTP 响应但本地落库失败，只需重试本地保存；进程重启后缓存丢失，
        # 可能按原 request_id 再次发送同一报文，接收端需按编号去重。
        key = state.task.request_id
        pending = self._pending_deliveries.get(key)
        if pending is not None and pending[0] == state.delivery_attempts:
            attempt = pending[1]
        else:
            client = permit.bind(self._result_client) if permit else self._result_client
            attempt = client.send(to_callback(outcome))
            self._pending_deliveries[key] = (state.delivery_attempts, attempt)
            if permit:
                self.service.report("RESULT", "SUCCESS" if attempt.delivered else
                                    classify(attempt.http_status, attempt.error == "TIMEOUT"), permit)
        delays = self._policy.delivery_retry_delays
        next_attempt = None
        if attempt.delivered:
            delivery_status = "DELIVERED"
        elif not manual and attempt.retryable and state.delivery_attempts < len(delays):
            delivery_status = "PENDING"
            next_attempt = (attempt.retry_at if attempt.retry_at is not None
                            else self._clock() + delays[state.delivery_attempts])
        else:
            delivery_status = "FAILED"
        if attempt.http_status == 429 and permit:
            until = attempt.retry_at if attempt.retry_at is not None else next_attempt
            permit.limits.defer("RESULT", max(0, until - self._clock()) if until is not None else next(iter(delays), 2))
        attempts = state.delivery_attempts + 1
        saved = self.store.save(replace(
            state, next_attempt_at=next_attempt, delivery_status=delivery_status,
            delivery_attempts=attempts, delivery_http_status=attempt.http_status,
        ), event=(self._clock(), "RESEND" if manual else "DELIVERY", delivery_status, attempt.error))
        self._pending_deliveries.pop(key, None)
        if saved and delivery_status != "PENDING":
            log_delivery(key, delivery_status, attempts, attempt.error)
