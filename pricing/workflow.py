import logging
import sqlite3
from collections.abc import Callable
from dataclasses import asdict, dataclass, replace
from math import isfinite
from threading import Lock
from pathlib import Path
from .faults import classify
from time import time

from anyio import CancelScope, sleep, to_thread

from integrations.result_http import DeliveryAttempt, ResultHttpClient

from .approval import ApprovalReviewRequired
from .contract import ToolResult
from .dispatch import Dispatcher
from .control_store import SubmissionGuard
from .service import ClientAccess, PricingService, is_price_rejection
from .verification import effective_deadline, verification_due, verification_guard
from .workflow_store import WorkLease, InvalidTask, PricingTask, TaskState, WorkflowStore


_FINAL = {"NO_CHANGE", "CONFIRMED", "REJECTED", "FAILED"}
_AWAITING_VERIFICATION = {"SUBMITTED", "UNKNOWN"}
_IDLE_INTERVAL = 0.25
_FAULT_DELAYS = (2.0, 5.0, 10.0)
_RECOVERY_INTERVAL = 30.0
_LISTING_WAIT = 2.0
_LOG = logging.getLogger(__name__)


@dataclass(frozen=True)
class WorkflowPolicy:
    verification_delays: tuple[float, ...] = (5.0, 5.0, 10.0)
    verification_attempts: int = 3
    verification_timeout: float = 60.0
    submission_retry_delays: tuple[float, ...] = (2.0, 5.0, 10.0)
    delivery_retry_delays: tuple[float, ...] = (2.0, 5.0, 10.0)

    concurrency: int = 10
    get_rps: int = 5
    post_rps: int = 2
    result_rps: int = 5
    fault_5xx_threshold: int = 5
    fault_timeout_threshold: int = 5
    fault_probe_interval: float = 30
    fault_recovery_successes: int = 2
    fault_max_pause: float = 1800
    state_dir: Path | None = None
    volume_id: str | None = None
    source_id: str | None = None

    def __post_init__(self) -> None:
        if any(type(n) is not int or n < 1 for n in (
                self.fault_5xx_threshold, self.fault_timeout_threshold, self.fault_recovery_successes)):
            raise ValueError("Invalid fault thresholds")
        if any(not isfinite(n) or n <= 0 for n in (self.fault_probe_interval, self.fault_max_pause)):
            raise ValueError("Fault intervals must be finite and positive")
        if type(self.concurrency) is not int or not 1 <= self.concurrency <= 20:
            raise ValueError("WORKFLOW_CONCURRENCY must be an integer from 1 to 20")
        if any(type(n) is not int or n < 1 for n in (self.get_rps, self.post_rps, self.result_rps)):
            raise ValueError("Request rates must be positive integers")
        if type(self.verification_attempts) is not int or self.verification_attempts < 1:
            raise ValueError("verification_attempts must be a positive integer")
        if not isfinite(self.verification_timeout) or self.verification_timeout <= 0:
            raise ValueError("verification_timeout must be positive and finite")
        delays = self.verification_delays + self.submission_retry_delays + self.delivery_retry_delays
        if not self.verification_delays or any(not isfinite(delay) or delay < 0 for delay in delays):
            raise ValueError("Retry delays must be finite and non-negative, with at least one verification delay")

    def verification_delay(self, attempts: int) -> float:
        return self.verification_delays[min(attempts, len(self.verification_delays) - 1)]


def _status(result: ToolResult) -> str:
    value = result["data"].get("execution_status")
    return value if isinstance(value, str) else ""


def _observation(data: dict[str, object]) -> dict[str, object] | None:
    if data.get("current_price") is None or data.get("observed_at") is None:
        return None
    return {
        "actual_price": data["current_price"],
        "actual_currency": data.get("observed_currency", data.get("currency")),
        "checked_at": data["observed_at"],
    }


class PricingWorkflow:
    def __init__(
        self,
        service: PricingService,
        access: ClientAccess,
        result_client: ResultHttpClient | None = None,
        *,
        policy: WorkflowPolicy = WorkflowPolicy(),
        clock: Callable[[], float] = time,
    ):
        self.service = service
        self.access = access
        self.store = WorkflowStore(service.store.path, clock=clock)
        self._result_client = result_client
        self._policy = policy
        self._clock = clock
        self._worker_lock = Lock()
        self._pending_fault: tuple[str, float, str, bool, int, str | None] | None = None
        self._recovery_due = 0.0
        self._pending_deliveries: dict[str, tuple[int, DeliveryAttempt]] = {}
        self._errors = 0
        self._progress: float | None = None
        self._heartbeat_due = 0.0

    def enqueue(self, task: PricingTask) -> TaskState:
        if not isinstance(task.request_id, str) or not task.request_id.strip() or len(task.request_id) > 128:
            raise ValueError("请求编号无效")
        return self.store.enqueue(self.access.client_id, task, self._clock())

    def get(self, request_id: str) -> TaskState | None:
        return self.store.get(self.access.client_id, request_id)

    async def run(self) -> None:
        """Run while the caller owns the pricing database's serving lease."""
        dispatcher = Dispatcher(self)
        failures = 0
        try:
            while True:
                try:
                    processed = await to_thread.run_sync(self._poll, dispatcher)
                except Exception as exc:
                    if isinstance(exc, sqlite3.Error):
                        dispatcher.faults.observe("DB", "DB_ERROR", self._clock())
                    if isinstance(exc, sqlite3.DatabaseError) and not isinstance(exc, sqlite3.OperationalError):
                        self._errors += 1
                        _LOG.critical("Database integrity uncertain; manual review required")
                        return
                    # The database may be unavailable even for the fault journal.
                    failures += 1
                    self._errors += 1
                    _LOG.error("workflow storage failure count=%d error=%s", failures, type(exc).__name__)
                    if failures > len(_FAULT_DELAYS):
                        if isinstance(exc, sqlite3.OperationalError):
                            await sleep(_RECOVERY_INTERVAL)
                            continue
                        _LOG.critical("workflow suspended until service restart")
                        return
                    await sleep(self._policy.fault_probe_interval if isinstance(exc, sqlite3.OperationalError)
                                else _FAULT_DELAYS[failures - 1])
                    continue
                failures = 0
                if not processed:
                    due = dispatcher.faults.store.snapshot()["DB"]["next_probe"]
                    await sleep(max(_IDLE_INTERVAL, due - self._clock()) if due is not None else _IDLE_INTERVAL)
        finally:
            with CancelScope(shield=True):
                try:
                    await to_thread.run_sync(dispatcher.close)
                    await to_thread.run_sync(self._heartbeat, "STOPPED")
                except Exception as exc:
                    _LOG.error("workflow stop heartbeat failed error=%s", type(exc).__name__)

    def _heartbeat(self, status: str) -> None:
        now = self._clock()
        self.store.heartbeat(self.access.client_id, now, status, self._progress, self._errors)
        self._heartbeat_due = now + 5.0

    def _poll(self, dispatcher=None) -> bool:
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
        if self._pending_fault is not None:
            self._flush_fault()
        if now >= self._recovery_due:
            self.store.resume_storage_faults(self.access.client_id, now, self._policy.verification_timeout)
            self._recovery_due = now + _RECOVERY_INTERVAL

    def run_once(self) -> bool:
        """Synchronous single step for offline callers. The live worker uses Dispatcher."""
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
        state = lease.state
        if state.outcome is not None:
            self._deliver(state, state.outcome, permit)
        elif state.verification_deadline is not None:
            self._verify(lease, state.verification_deadline, permit)
        else:
            self._submit(lease, permit)

    def _completed(self, lease, error):
        if error is not None:
            self._record_fault(lease.state.task.request_id, error, lease.version, lease.token)
        else:
            self._errors = 0
            self._progress = self._clock()

    def _record_fault(self, request_id: str, exc: Exception, version: int, token: str | None) -> None:
        self._errors += 1
        transient = isinstance(exc, (sqlite3.OperationalError, TimeoutError, ConnectionError))
        # If both writes fail, retry only the journal before taking more work.
        # Startup recovery covers process loss while this write is outstanding.
        self._pending_fault = request_id, self._clock(), type(exc).__name__, transient, version, token
        self._flush_fault()

    def _flush_fault(self) -> None:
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
        if status == "CANCELLED":
            # The cancellation transaction already owns the result and invalidated this lease.
            return
        if status in _AWAITING_VERIFICATION:
            record = self.service.store.get(state.client_id, state.task.request_id)
            t0 = record.submission_t0 if record is not None else None
            if t0 is None:
                self._finish(state, {
                    **result, "code": "SUBMISSION_TIME_UNKNOWN", "message": "提交时间无法核实，需人工确认",
                }, "UNKNOWN")
                return
            deadline = effective_deadline(t0, state.paused_seconds, self._policy.verification_timeout)
            if self._clock() >= deadline:
                self._verification_timeout(state, result)
                return
            observed_at = result["data"].get("observed_at")
            self.store.save(replace(
                state, verification_deadline=deadline,
                precheck_observed_at=observed_at if isinstance(observed_at, str) else None,
                next_attempt_at=min(t0 + self._policy.verification_delay(0), deadline),
            ))
            return
        if status in _FINAL:
            self._finish(state, result, status)
            return

        if status == "SUBMITTING" or (status == "PRECHECK" and not result["retryable"]):
            # Wait for the owner without consuming P1 retries or starting the P3 window.
            self.store.save(replace(state, next_attempt_at=self._clock() + _IDLE_INTERVAL))
            return
        retry_delays = self._policy.submission_retry_delays
        if result["retryable"]:
            if state.submission_attempts < len(retry_delays):
                self.store.save(replace(
                    state, submission_attempts=state.submission_attempts + 1,
                    next_attempt_at=result["data"].get("retry_at", self._clock() + retry_delays[state.submission_attempts]),
                ))
                return
            self._finish(state, result, "FAILED")
            return
        self._finish(state, result, "REJECTED")

    def _wait_for_listing(self, state: TaskState, result: ToolResult) -> None:
        """Queue behind another request on the same listing without spending submission retries."""
        task, target, _ = state.task.normalized()
        now = self._clock()
        hold = self.service.store.listing_hold(target, now, self._policy.verification_timeout)
        if hold != "LOCKED":
            self.store.save(replace(state, next_attempt_at=now + _LISTING_WAIT))
            return
        data = {"request_id": task.request_id, "approval_id": task.approval_id, "operator_id": task.operator_id,
                "shop": task.shop, "seller_sku": task.seller_sku, "marketplace": task.marketplace,
                "new_price": task.new_price}
        # Retryable on purpose: _finish closes the never-claimed precheck in the same transaction,
        # so a replay of this request returns the reported failure instead of submitting.
        self._finish(state, {
            "ok": False, "retryable": True, "code": "LISTING_LOCKED",
            "message": "该商品存在待人工核实的调价，处理后请重新下发", "data": data,
        }, "FAILED")

    def _verify(self, lease: WorkLease, deadline: float, permit=None) -> None:
        state = lease.state
        with verification_guard(self.store.path, state.task.request_id) as guard:
            self._verify_locked(lease, deadline, guard, permit)

    def _verify_locked(self, lease, deadline, guard, permit=None):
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
        if self._verification_exhausted(state, deadline):
            self._verification_timeout(state, record.result)
            return
        t0 = state.submission_t0
        if t0 is None:
            # Legacy rows retain the existing deadline, never a new window.
            t0 = deadline - self._policy.verification_timeout - state.paused_seconds
        planned = verification_due(t0, state.verification_attempts, state.paused_seconds, self._policy)
        if not state.resume_due and planned is not None and planned > self._clock():
            self.store.save(replace(state, next_attempt_at=min(planned, deadline)))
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
        if self._clock() >= deadline:
            self._verification_timeout(state, record.result)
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
        elif not result["ok"] and not result["retryable"]:
            self._finish(state, result, "UNKNOWN", fallback_data=record.result["data"])
        elif self._verification_exhausted(state, deadline):
            self._verification_timeout(state, result)
        else:
            due = verification_due(t0, state.verification_attempts, state.paused_seconds, self._policy)
            due = max(due, result["data"].get("retry_at", self._clock()))
            self.store.save(replace(state, next_attempt_at=min(max(self._clock(), due), deadline)))

    def _verification_exhausted(self, state: TaskState, deadline: float) -> bool:
        return state.verification_attempts >= self._policy.verification_attempts or self._clock() >= deadline

    def _verification_timeout(self, state: TaskState, result: ToolResult) -> None:
        self._finish(state, {
            **result, "code": "PRICE_VERIFICATION_TIMEOUT", "message": "达到回查上限，调价结果待核实",
        }, "UNKNOWN")

    @staticmethod
    def _with_observation(state: TaskState, result: ToolResult) -> TaskState:
        data = result["data"]
        if data.get("observed_at") != state.precheck_observed_at:
            observation = _observation(data)
            if observation is not None:
                return replace(state, observation=observation)
        return state

    def _finish(
        self, state: TaskState, result: ToolResult, status: str, *, fallback_data: dict[str, object] | None = None,
    ) -> None:
        data = {**(fallback_data or {}), **result["data"]}
        task = state.task
        observation = state.observation
        if status in {"CONFIRMED", "NO_CHANGE"} or (status == "REJECTED" and data.get("amazon_submission_id")):
            observation = _observation(data) or observation
        outcome = {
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
            **(observation or {}),
        }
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
        # Persist the final result and pending delivery in the same transaction.
        enabled = self._result_client is not None
        finished = replace(
            state, observation=observation, outcome=outcome, delivery_status="PENDING" if enabled else "DISABLED",
            next_attempt_at=self._clock() if enabled else None,
        )
        exhausted = result if status == "FAILED" and result["retryable"] else None
        if not self.store.save(finished, exhausted=exhausted, event=(self._clock(), "OUTCOME", status, None)):
            # A concurrent MCP claim won. Read its receipt on the next step instead of publishing a stale failure.
            self.store.save(replace(state, next_attempt_at=self._clock() + _IDLE_INTERVAL))

    def _deliver(self, state: TaskState, outcome: dict[str, object], permit=None) -> None:
        if self._result_client is None or state.delivery_status not in {"PENDING", "RESEND_PENDING"}:
            raise ValueError("Invalid pending delivery")
        manual = state.delivery_status == "RESEND_PENDING"
        # A known HTTP response needs only a local write retry. A process restart
        # loses this cache and can redeliver the original request_id and payload.
        key = state.task.request_id
        pending = self._pending_deliveries.get(key)
        if pending is not None and pending[0] == state.delivery_attempts:
            attempt = pending[1]
        else:
            client = permit.bind(self._result_client) if permit else self._result_client
            attempt = client.send(outcome)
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
        self.store.save(replace(
            state, next_attempt_at=next_attempt, delivery_status=delivery_status,
            delivery_attempts=state.delivery_attempts + 1, delivery_http_status=attempt.http_status,
        ), event=(self._clock(), "RESEND" if manual else "DELIVERY", delivery_status, attempt.error))
        self._pending_deliveries.pop(key, None)
        if delivery_status == "FAILED":
            _LOG.error("result delivery failed request=%r reason=%s", state.task.request_id, attempt.error)
