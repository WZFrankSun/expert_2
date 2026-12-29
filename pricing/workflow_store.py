import json
from collections.abc import Callable
from dataclasses import asdict, dataclass, field, replace
from time import time
from uuid import uuid4

from .contract import PricingTask, ToolResult
from .control_store import ControlStore
from .db.errors import TRANSIENT_NAMES, CommitUncertain
from .db.pool import Pool
from .db.tx import Tx, tx
from .log_fields import log_outcome
from .verification import FINAL_CHECK_LEAD, effective_deadline, final_check_lead, pause_delta
from .store import ExecutionStore, check_request


_FINAL_RESULTS = {"CANCELLED", "CONFIRMED", "NO_CHANGE", "FAILED", "REJECTED"}

# 任务状态、租约和结构化存储：每次修改都带 version + claim_token 乐观锁，
# 确保迟到的线程不能覆盖新的领取者或改写已回传的结论。


@dataclass(frozen=True)
class TaskState:
    """从 pricing_tasks 表解码出的不可变任务快照。"""

    client_id: str
    task: PricingTask
    next_attempt_at: float | None
    submission_attempts: int
    verification_attempts: int
    verification_deadline: float | None
    precheck_observed_at: str | None
    observation: dict[str, object] | None
    outcome: dict[str, object] | None
    delivery_status: str
    delivery_attempts: int
    delivery_http_status: int | None
    newly_enqueued: bool = field(default=False, compare=False)

    submission_t0: float | None = None
    paused_seconds: float = 0.0
    total_paused: float = 0.0
    resume_due: bool = False
    version: int = field(default=0, compare=False)
    token: str | None = field(default=None, compare=False, repr=False)
    stage: str = field(default="PRECHECK", compare=False)
    post_epoch: int | None = None


@dataclass(frozen=True)
class WorkLease:
    """一次任务领取凭证：携带领取时的状态版本和唯一 token。"""
    state: TaskState
    kind: str
    version: int
    token: str
    pause_epoch: int = 0


class InvalidTask(ValueError):
    """持久化任务载荷无法解码或与请求身份不一致。"""
    def __init__(self, row):
        self.request_id = row["request_id"]
        self.version = row["version"]
        super().__init__("Invalid stored task")


def read_state(row) -> TaskState:
    """把数据库行解码为任务快照，并校验请求标识和回传载荷的一致性。"""
    state = TaskState(
        row["client_id"], PricingTask(**json.loads(row["task"])), row["next_attempt_at"],
        row["submission_attempts"], row["verification_attempts"], row["verification_deadline"],
        row["precheck_observed_at"], json.loads(row["observation"]), json.loads(row["outcome"]),
        row["delivery_status"], row["delivery_attempts"], row["delivery_http_status"],
        submission_t0=row["submission_t0"], paused_seconds=row["paused_seconds"],
        total_paused=row["total_paused"], resume_due=bool(row["resume_due"]),
        version=row["version"], stage=row["stage"], post_epoch=row["post_epoch"],
    )
    if state.task.request_id != row["request_id"]:
        raise ValueError("Invalid stored request identity")
    if state.outcome is None:
        if state.delivery_status != "NOT_READY":
            raise ValueError("Missing stored delivery payload")
    elif state.outcome.get("request_id") != row["request_id"] or state.delivery_status == "NOT_READY":
        raise ValueError("Invalid stored delivery payload")
    return state


class WorkflowStore:
    """异步任务及其事件、健康心跳的 MySQL 适配层。

    表结构与租约失效触发器 invalidate_work_claim 由 db/migrations/V001 创建。
    注意触发器语义与 SQLite 版的差别：MySQL 只在被监控列的值真正变化时才推进 version 并清空 claim_token，
    因此依赖“释放租约”的更新语句都显式写出 version=version+1, claim_token=NULL。
    """

    def __init__(self, pool: Pool, *, clock: Callable[[], float] = time):
        self.pool = pool
        self._clock = clock
        self._lost_claims: list[tuple[str, str]] = []

    @staticmethod
    def event(db, client_id, request_id, now, kind, status, detail=None, actor=None):
        """写入一条工作流审计事件。"""
        db.execute("""
            INSERT INTO workflow_events (client_id, request_id, event_at, kind, status, detail, actor)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
        """, (client_id, request_id, now, kind, status, detail, actor))

    def heartbeat(self, client_id: str, now: float, status: str, progress: float | None, errors: int) -> None:
        """更新工作流健康心跳；保留最近一次成功处理时间。"""
        with tx(self.pool) as db:
            db.execute("""
                INSERT INTO workflow_health (client_id, status, heartbeat_at, last_progress_at, consecutive_errors)
                VALUES (%s, %s, %s, %s, %s) AS new
                ON DUPLICATE KEY UPDATE status = new.status, heartbeat_at = new.heartbeat_at,
                    last_progress_at = COALESCE(new.last_progress_at, workflow_health.last_progress_at),
                    consecutive_errors = new.consecutive_errors
            """, (client_id, status, now, progress, errors))

    @staticmethod
    def _resume_state(row, now: float, timeout: float) -> TaskState | None:
        """判断一条因存储错误被隔离的任务能否安全恢复，并算出恢复后的状态。"""
        state = read_state(row)
        if state.outcome is not None:
            # 人工核对可能已改变执行结论；只接受仍与任务身份匹配的已完成结果。
            outcome = state.outcome
            if (outcome.get("status") not in _FINAL_RESULTS | {"UNKNOWN"}
                    or outcome.get("shop") != state.task.shop
                    or outcome.get("seller_sku") != state.task.seller_sku
                    or outcome.get("marketplace") != state.task.marketplace):
                return None
            return state
        if row["fingerprint"] is None:
            # 领取前就中断，尚无执行记录：没有 SUBMITTING 就不可能提交过，从预查重新开始。
            return state if state.stage == "PRECHECK" and state.submission_t0 is None else None
        if state.task.normalized()[2] != row["fingerprint"]:
            return None
        data = json.loads(row["result"])["data"]
        status = row["status"]
        if data["request_id"] != state.task.request_id or data["execution_status"] != status:
            return None
        if status in {"PRECHECK", "SUBMITTING"}:
            # 通过幂等领取重新接回执行者，不提前启动 P3 回查计时。
            return state
        if status in {"SUBMITTED", "UNKNOWN"}:
            if not row["occupied"] or not isinstance(data.get("observed_at"), str):
                return None
        elif status not in _FINAL_RESULTS:
            return None
        if state.verification_deadline is not None:
            return state
        if status in {"SUBMITTED", "UNKNOWN"}:
            # 原始提交时刻丢失时退回 _submit 做幂等回执查询。
            if row["execution_t0"] is None:
                return state
            now = row["execution_t0"]
        # _verify 会先消费终态回执，再检查 P3 回查预算。
        observed = data.get("observed_at")
        return replace(state, verification_deadline=now + timeout,
                       precheck_observed_at=observed if isinstance(observed, str) else None)

    def resume_storage_faults(self, client_id: str, now: float, timeout: float, step: float) -> None:
        """恢复最近一次持久化阶段，不重放已经完成的提交。"""
        with tx(self.pool) as db:
            rows = db.execute(f"""
                SELECT t.*, e.fingerprint, e.result, e.status, e.occupied, e.submission_t0 AS execution_t0
                FROM pricing_tasks t LEFT JOIN executions e USING(client_id, request_id)
                JOIN workflow_events f ON f.id = (
                    SELECT max(id) FROM workflow_events w WHERE w.client_id=t.client_id
                    AND w.request_id=t.request_id AND w.kind='FAULT')
                WHERE t.client_id=%s AND t.next_attempt_at IS NULL
                  AND t.delivery_status IN ('NOT_READY','PENDING','RESEND_PENDING')
                  AND f.status='ISOLATED' AND f.detail IN ({", ".join(["%s"] * len(TRANSIENT_NAMES))})
                FOR UPDATE OF t
            """, (client_id, *TRANSIENT_NAMES)).fetchall()
            slot = now + final_check_lead(timeout)
            for row in rows:
                try:
                    state = self._resume_state(row, now, timeout)
                except (KeyError, TypeError, ValueError, AttributeError, RecursionError):
                    continue
                if state is None:
                    continue
                if (state.outcome is None and state.verification_deadline is not None
                        and state.verification_deadline < slot):
                    # 隔离期间已到期的任务，恢复后仍先读一次价再下结论；多条同时到期时依次错开。
                    state = replace(state, verification_deadline=slot)
                    slot += step
                db.execute("""
                    UPDATE pricing_tasks SET next_attempt_at=%s, verification_deadline=%s, precheck_observed_at=%s,
                        version=version+1, claim_token=NULL
                    WHERE client_id=%s AND request_id=%s
                """, (now, state.verification_deadline, state.precheck_observed_at, client_id, state.task.request_id))
                self.event(db, client_id, state.task.request_id, now, "FAULT", "RESUMED")

    def isolated(self, client_id: str, now: float, limit: float) -> tuple[list[TaskState], list[str]]:
        """列出不会再自动恢复、又没有结论的隔离任务：错误不可恢复，或首次隔离已满 limit 秒。

        返回可收尾的任务，以及内容损坏、无法解码的请求编号。
        """
        with tx(self.pool) as db:
            rows = db.execute(f"""
                SELECT t.* FROM pricing_tasks t
                JOIN workflow_events f ON f.id = (
                    SELECT max(id) FROM workflow_events w WHERE w.client_id=t.client_id
                    AND w.request_id=t.request_id AND w.kind='FAULT')
                WHERE t.client_id=%s AND t.next_attempt_at IS NULL AND t.claim_token IS NULL
                  AND t.delivery_status='NOT_READY' AND f.status='ISOLATED'
                  AND (f.detail IS NULL OR f.detail NOT IN ({", ".join(["%s"] * len(TRANSIENT_NAMES))})
                       OR (SELECT min(event_at) FROM workflow_events w WHERE w.client_id=t.client_id
                           AND w.request_id=t.request_id AND w.kind='FAULT' AND w.status='ISOLATED'
                           AND w.id > COALESCE((SELECT max(id) FROM workflow_events q WHERE q.client_id=t.client_id
                               AND q.request_id=t.request_id AND q.kind='ENQUEUE'), 0)) <= %s)
                ORDER BY t.request_id
            """, (client_id, *TRANSIENT_NAMES, now - limit)).fetchall()
        states, broken = [], []
        for row in rows:
            try:
                states.append(read_state(row))
            except (KeyError, TypeError, ValueError, AttributeError, RecursionError):
                broken.append(row["request_id"])
        return states, broken

    def extend_overdue(self, client_id: str, now: float, timeout: float, step: float) -> int:
        """服务启动后调用一次：停机期间到期或来不及再查的回查任务，顺延到还能读一次价。

        多条任务按原截止时间排队，依次错开 step 秒，避免同时到期后排不上读价就报超时。
        旧版本按较短窗口保存的截止时间，补足到受理后 timeout 秒。
        """
        with tx(self.pool) as db:
            return db.execute("""
                UPDATE pricing_tasks t JOIN (
                    SELECT client_id, request_id, GREATEST(
                        COALESCE(submission_t0 + %s + paused_seconds, verification_deadline),
                        %s + %s * (ROW_NUMBER() OVER (ORDER BY verification_deadline, request_id) - 1)) AS deadline
                    FROM pricing_tasks WHERE client_id=%s AND stage='VERIFY'
                      AND claim_token IS NULL AND paused_at IS NULL AND next_attempt_at IS NOT NULL
                ) s USING(client_id, request_id)
                SET t.verification_deadline=s.deadline, t.next_attempt_at=%s, t.resume_due=1, t.version=t.version+1
                WHERE t.verification_deadline < s.deadline - 0.001  -- 忽略浮点误差，未到期的任务不受影响
            """, (timeout, now + final_check_lead(timeout), step, client_id, now)).rowcount

    def fault(self, client_id: str, request_id: str, now: float, error: str, delays: tuple[float, ...], *, transient: bool,
        version: int, token: str | None,
    ) -> str:
        """记录任务执行异常并决定退避重试还是隔离；不解析可能损坏的任务载荷。"""
        with tx(self.pool) as db:
            row = self.find(db, client_id, request_id, lock=True)
            if row is None or row["version"] != version or row["claim_token"] != token:
                return "STALE"
            count = db.execute("""
                SELECT count(*) FROM workflow_events WHERE client_id=%s AND request_id=%s
                    AND kind='FAULT' AND status='RETRY' AND id > coalesce((
                        SELECT max(id) FROM workflow_events WHERE client_id=%s AND request_id=%s
                            AND kind='FAULT' AND status='RESUMED'
                    ), 0)
            """, (client_id, request_id, client_id, request_id)).fetchone()[0]
            # P2 客户端异常可能在 P3 计划建立前就留下 UNKNOWN；这种情况按 request_id 恢复，
            # 故障处理本身绝不解析执行记录 JSON。
            readback = db.execute("""
                SELECT 1 FROM executions e JOIN pricing_tasks t USING(client_id, request_id)
                WHERE e.client_id=%s AND e.request_id=%s AND e.status IN ('UNKNOWN','SUBMITTED')
                    AND t.verification_deadline IS NULL AND t.delivery_status='NOT_READY'
            """, (client_id, request_id)).fetchone()
            due = now + delays[count] if (transient or readback) and count < len(delays) else None
            status = "RETRY" if due is not None else "ISOLATED"
            db.execute("UPDATE pricing_tasks SET next_attempt_at=%s, version=version+1, claim_token=NULL "
                       "WHERE client_id=%s AND request_id=%s", (due, client_id, request_id))
            self.event(db, client_id, request_id, now, "FAULT", status, error)
            return status

    @staticmethod
    def find(db: Tx, client_id: str, request_id: str, *, lock: bool = False):
        """按 (client_id, request_id) 查询任务原始行；lock=True 时加行锁，用于读后写。"""
        return db.execute(
            "SELECT * FROM pricing_tasks WHERE client_id = %s AND request_id = %s" + (" FOR UPDATE" if lock else ""),
            (client_id, request_id),
        ).fetchone()

    def get(self, client_id: str, request_id: str) -> TaskState | None:
        """读取并解码单条任务状态。"""
        with tx(self.pool) as db:
            row = self.find(db, client_id, request_id)
            return read_state(row) if row is not None else None

    def enqueue(self, client_id: str, task: PricingTask, now: float, *, source: str | None = None) -> TaskState:
        """幂等入队：同编号同参数不重复插入，参数冲突时由 check_request 拒绝。source 为任务来源，MCP 任务有人在等结果。

        MCP 再次发来确定没有提交过的任务（结论带 rerun 标记）时重新执行，与新任务一样处理。
        """
        task, _, fingerprint = task.normalized()
        payload = json.dumps(asdict(task), ensure_ascii=False)
        # 同一请求编号的跨入口写入由命名锁串行化；任务行是否已存在在锁内判断，
        # 不用 INSERT IGNORE / ON DUPLICATE KEY（前者会吞掉截断等错误，后者在 FOUND_ROWS 下无法区分“已存在”）。
        with tx(self.pool, request_lock=task.request_id) as db:
            check_request(db, client_id, task.request_id, fingerprint)
            existing = self.find(db, client_id, task.request_id, lock=True)
            inserted = existing is None
            if inserted:
                db.execute("""
                    INSERT INTO pricing_tasks (client_id, request_id, task, next_attempt_at, submission_t0)
                    VALUES (%s, %s, %s, %s, (SELECT submission_t0 FROM executions WHERE client_id=%s AND request_id=%s))
                """, (client_id, task.request_id, payload, now, client_id, task.request_id))
                self.event(db, client_id, task.request_id, now, "ENQUEUE", "QUEUED", source)
            elif source is not None and (read_state(existing).outcome or {}).get("rerun"):
                self._reopen(db, client_id, task.request_id, existing["version"] + 1, now, source)
                inserted = True
            row = self.find(db, client_id, task.request_id)
            if row is None:
                raise RuntimeError("调价任务未写入持久存储")
            return replace(read_state(row), newly_enqueued=inserted)

    def _reopen(self, db: Tx, client_id: str, request_id: str, version: int, now: float, source: str) -> None:
        """清除上一次执行，把任务恢复为刚入队的状态。事件全部保留，最后一条 ENQUEUE 之后的属于这一次。"""
        ExecutionStore.reopen(db, client_id, request_id, version)
        db.execute("""
            UPDATE pricing_tasks SET next_attempt_at=%s, submission_attempts=0, precheck_observed_at=NULL,
                observation='null', outcome='null', delivery_status='NOT_READY', paused_at=NULL, total_paused=0,
                paused_seconds=0, fault_version=0, fault_active=0, pause_cursor=%s, remaining_seconds=NULL,
                resume_due=0, ready_at=NULL, post_epoch=NULL, version=%s, claim_token=NULL
            WHERE client_id=%s AND request_id=%s
        """, (now, now, version, client_id, request_id))
        last = self._last_fault(db, client_id, request_id)
        if last in {"RETRY", "ISOLATED"}:
            self.event(db, client_id, request_id, now, "FAULT", "RESUMED")
        self.event(db, client_id, request_id, now, "ENQUEUE", "REOPENED", source)

    @staticmethod
    def _last_fault(db: Tx, client_id: str, request_id: str) -> str | None:
        row = db.execute("""
            SELECT status FROM workflow_events
            WHERE client_id=%s AND request_id=%s AND kind='FAULT' ORDER BY id DESC LIMIT 1
        """, (client_id, request_id)).fetchone()
        return row["status"] if row else None

    def source(self, client_id: str, request_id: str) -> str | None:
        """任务最近一次入队的来源；Kafka 任务和旧版本任务为 None。"""
        with tx(self.pool) as db:
            row = db.execute("""
                SELECT detail FROM workflow_events
                WHERE client_id=%s AND request_id=%s AND kind='ENQUEUE' ORDER BY id DESC LIMIT 1
            """, (client_id, request_id)).fetchone()
            return row["detail"] if row else None

    def answered_failed(self, client_id: str, request_id: str) -> bool:
        """本次执行是否已向调用方返回过失败。"""
        with tx(self.pool) as db:
            return self._answered(db, client_id, request_id)

    @staticmethod
    def _answered(db: Tx, client_id: str, request_id: str) -> bool:
        return db.execute("""
            SELECT 1 FROM workflow_events WHERE client_id=%s AND request_id=%s AND kind='REPLY' AND id > COALESCE((
                SELECT max(id) FROM workflow_events WHERE client_id=%s AND request_id=%s AND kind='ENQUEUE'), 0) LIMIT 1
        """, (client_id, request_id, client_id, request_id)).fetchone() is not None

    def reply_lost(self, client_id: str, request_id: str, now: float) -> bool:
        """调用方没有收到已保存的结论：补记为已返回失败。本次执行已经记过时返回 False。"""
        with tx(self.pool) as db:
            self.find(db, client_id, request_id, lock=True)
            if self._answered(db, client_id, request_id):
                return False
            self.event(db, client_id, request_id, now, "REPLY", "FAILED")
            return True

    def unanswered(self, client_id: str, before: float) -> list[str]:
        """列出 before 之前收到、没有结论也没有给出答复的 MCP 请求编号。

        还没提交的总要列出：对重复请求答复过“仍在处理”，不代表第一次请求已得到答复。
        """
        with tx(self.pool) as db:
            return [row[0] for row in db.execute("""
                SELECT t.request_id FROM pricing_tasks t JOIN workflow_events q ON q.id = (
                    SELECT max(id) FROM workflow_events w WHERE w.client_id=t.client_id
                    AND w.request_id=t.request_id AND w.kind='ENQUEUE')
                WHERE t.client_id=%s AND t.stage IN ('PRECHECK','VERIFY') AND q.detail='MCP' AND q.event_at<%s
                  AND (t.stage='PRECHECK' OR NOT EXISTS (
                      SELECT 1 FROM workflow_events r WHERE r.client_id=t.client_id
                      AND r.request_id=t.request_id AND r.kind='REPLY' AND r.id>q.id))
                ORDER BY t.request_id
            """, (client_id, before))]

    def reply_unconfirmed(self, client_id: str, request_id: str, now: float) -> TaskState | None:
        """记下已向调用方返回失败。锁定任务后重读：刚好已有结论时不记，直接返回该结论。"""
        with tx(self.pool) as db:
            row = self.find(db, client_id, request_id, lock=True)
            if row is None:
                return None
            state = read_state(row)
            if state.outcome is None:
                self.event(db, client_id, request_id, now, "REPLY", "FAILED")
            return state

    @staticmethod
    def due_row(db: Tx, client_id: str, now: float, kind: str, paused: bool = False, *, claim: bool = False):
        """按阶段和下一次执行时间选出下一条可领取任务，并处理全局暂停。

        claim=True 时用 FOR UPDATE SKIP LOCKED 锁住选中的行，跳过其他事务正在领取的任务。
        """
        if kind not in {"ANY", "BUSINESS", "PRECHECK", "VERIFY", "DELIVERY", "NEW", "POST", "EXPIRED"}:
            raise ValueError("Invalid work stage")
        return db.execute("""
            SELECT *, CASE WHEN stage='VERIFY' AND verification_deadline<=%s THEN verification_deadline END
                          AS urgent_deadline
            FROM pricing_tasks WHERE client_id=%s AND next_attempt_at<=%s
              AND claim_token IS NULL AND paused_at IS NULL
              AND (%s='ANY' OR (%s='BUSINESS' AND stage<>'DELIVERY') OR stage=%s
                   OR (%s='NEW' AND stage='PRECHECK' AND post_epoch IS NULL)
                   OR (%s='POST' AND stage='PRECHECK' AND post_epoch IS NOT NULL)
                   OR (%s='EXPIRED' AND stage='VERIFY' AND verification_deadline<=%s))
              AND (NOT %s OR stage<>'PRECHECK' OR EXISTS (
                  SELECT 1 FROM executions e WHERE e.client_id=pricing_tasks.client_id
                    AND e.request_id=pricing_tasks.request_id AND e.status<>'PRECHECK'
              ))
            ORDER BY urgent_deadline IS NULL, urgent_deadline ASC, next_attempt_at, request_id LIMIT 1
        """ + (" FOR UPDATE SKIP LOCKED" if claim else ""),
            (now + FINAL_CHECK_LEAD, client_id, now, kind, kind, kind, kind, kind, kind, now, paused)).fetchone()

    def reconcile_pauses(self, client_id: str, now: float) -> int:
        """每个未领取步骤只计算一次暂停影响；已领取的步骤保留租约直到回写。"""
        version, intervals = self.faults.pause_history()
        if not intervals:
            return 0
        changed = 0
        limited: list[dict[str, object]] = []
        with tx(self.pool) as db:
            rows = db.execute("""
                SELECT t.*, e.status AS execution, e.result AS receipt, e.submission_t0 AS receipt_at,
                    (SELECT min(event_at) FROM workflow_events w WHERE w.client_id=t.client_id
                      AND w.request_id=t.request_id AND w.kind='ENQUEUE') AS created,
                    (SELECT max(event_at) FROM workflow_events w WHERE w.client_id=t.client_id
                      AND w.request_id=t.request_id AND w.kind='OUTCOME' AND t.outcome<>'null') AS finished
                FROM pricing_tasks t LEFT JOIN executions e USING(client_id, request_id)
                WHERE t.client_id=%s AND t.claim_token IS NULL AND t.next_attempt_at IS NOT NULL
                  AND (t.fault_version<%s OR t.fault_active=1)
                FOR UPDATE OF t
            """, (client_id, version)).fetchall()
            for row in rows:
                try:
                    state = read_state(row)
                except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
                    continue  # 无法解码的载荷交给通用的无效任务隔离逻辑处理。
                changed += self._account(db, row, state, now, version, intervals, limited)
        for outcome in limited:  # 事务提交后才记录最终结果
            log_outcome(outcome)
        return changed

    def _account(self, db, row, state, now, version, intervals, limited):
        """按故障暂停区间累计任务被暂停的时长，并顺延回查截止时间；因暂停超限产生的最终结论追加到 limited。"""
        policy = self.policy
        since = row["pause_cursor"] if row["pause_cursor"] is not None else row["created"]
        if since is None:
            since = state.submission_t0 if state.submission_t0 is not None else state.next_attempt_at
        if now < since:
            return 0
        t0 = state.submission_t0 if state.submission_t0 is not None else row["receipt_at"]
        verifying = state.outcome is None and (state.stage == "VERIFY" or
                    (t0 is not None and row["execution"] in ("UNKNOWN", "SUBMITTED")))
        deadline = state.verification_deadline if verifying else None
        if verifying and deadline is None:
            deadline = effective_deadline(t0, state.paused_seconds, policy.verification_timeout)
        if deadline is not None and t0 is None:
            t0 = deadline - policy.verification_timeout - state.paused_seconds
        delta, window, active = pause_delta(intervals, since, now, row["ready_at"], t0,
                                             row["finished"], deadline)
        total = max(state.total_paused, min(policy.fault_max_pause, state.total_paused + delta))
        paused = state.paused_seconds + min(window, total - state.total_paused)
        due = state.next_attempt_at
        immediate = state.resume_due
        remaining = None
        if verifying:
            deadline += paused - state.paused_seconds
            remaining = max(0, deadline - now)
            if remaining:
                if window or row["paused_at"] is not None:
                    immediate = True
                    due = now
            else:
                due = now
        # POST 和 RESULT 必须保持可领取，才能让故障控制器执行唯一的真实探针。
        frozen = active if verifying or (state.outcome is None and state.post_epoch is None) else None
        db.execute("""UPDATE pricing_tasks SET total_paused=%s, paused_seconds=%s, paused_at=%s, pause_cursor=%s,
                   fault_version=%s, fault_active=%s, remaining_seconds=%s, resume_due=%s, next_attempt_at=%s,
                   verification_deadline=coalesce(%s,verification_deadline), submission_t0=coalesce(submission_t0,%s)
                   WHERE client_id=%s AND request_id=%s""",
                   (total, paused, frozen, now, version, active is not None, remaining, immediate, due, deadline,
                    t0, state.client_id, state.task.request_id))
        if total >= policy.fault_max_pause and not state.outcome:
            outcome = self._pause_limit(db, row, state, now)
            if outcome is not None:
                limited.append(outcome)
        return 1

    def _pause_limit(self, db, row, state, now):
        """暂停总时长达到上限时，把未完成任务转为 UNKNOWN/FAILED、释放商品并安排回传，返回写入的最终结论。"""
        task, target, fingerprint = state.task.normalized()
        owner = state.client_id, task.request_id
        if row["execution"] in _FINAL_RESULTS:
            return None
        submitted = row["execution"] in {"SUBMITTING", "SUBMITTED", "UNKNOWN"} or state.submission_t0 is not None
        status = "UNKNOWN" if submitted else "FAILED"
        message = ("接口故障超过时限，未能确认调价结果，请核对现价后再调价" if submitted
                   else "接口故障超过时限，未提交改价，请重新确认后下发")
        data = json.loads(row["receipt"])["data"] if row["receipt"] else {"request_id": task.request_id}
        result = dict(ok=False, retryable=False, code="SYSTEM_PAUSE_LIMIT", message=message, data=data)
        if not submitted and not ExecutionStore.close_precheck(
                db, *owner, fingerprint, target, result, approval_id=task.approval_id,
                close_ready=state.post_epoch is not None):
            return None  # 单独的 MCP 持有者仍在执行自己的预查，不能在这里关闭它。
        freed = submitted and self._release(db, state)
        if freed == "FINAL":
            return None  # 读取期间已有真实结论，由下一步采用。
        outcome = dict(request_id=task.request_id, shop=task.shop, seller_sku=task.seller_sku,
                       marketplace=task.marketplace, old_price=data.get("old_price"), target_price=task.new_price,
                       currency=data.get("currency"), actual_price=None, actual_currency=None, checked_at=None,
                       amazon_submission_id=data.get("amazon_submission_id"), status=status,
                       code=result["code"], message=message)
        outcome.update(state.observation or {})
        db.execute("""UPDATE pricing_tasks SET outcome=%s, delivery_status=%s, next_attempt_at=%s, paused_at=NULL,
                      fault_active=0, resume_due=0, post_epoch=NULL WHERE client_id=%s AND request_id=%s""",
                   (json.dumps(outcome, ensure_ascii=False), "PENDING" if self.callback_enabled else "DISABLED",
                    now if self.callback_enabled else None, *owner))
        self.event(db, *owner, now, "PAUSE_LIMIT", status, result["code"])
        self.event(db, *owner, now, "OUTCOME", status)
        if freed == "RELEASED":
            self.event(db, *owner, now, "RELEASE", "RELEASED", "AUTO")
        return outcome

    def probe_target(self, access):
        """只选择真实且已授权的 Listing 作为只读恢复探针目标。"""
        with tx(self.pool) as db:
            # MySQL 没有 rowid：按入队事件的先后倒序，等价于“最近入队的任务优先”。
            for row in db.execute("""
                    SELECT t.task FROM pricing_tasks t WHERE t.client_id=%s ORDER BY (
                        SELECT MAX(w.id) FROM workflow_events w WHERE w.client_id=t.client_id
                          AND w.request_id=t.request_id AND w.kind='ENQUEUE') DESC, t.request_id DESC
                    """, (access.client_id,)):
                try:
                    task, target, _ = PricingTask(**json.loads(row[0])).normalized()
                except (ValueError, KeyError, TypeError, RecursionError):
                    continue
                if (access.can_read and task.shop in access.allowed_shops
                        and task.marketplace in access.allowed_marketplaces):
                    return target
        return None

    def due_heads(self, client_id, now, kinds):
        """只查看各阶段队列头部，不额外领取任何租约。"""
        with tx(self.pool) as db:
            paused, _ = ControlStore.read(db)
            heads = {}
            for kind in kinds:
                row = self.due_row(db, client_id, now, kind, paused)
                if row is not None:
                    heads[kind] = row["next_attempt_at"], row["verification_deadline"]
            return heads

    def claim_due(self, client_id: str, now: float, kind: str) -> WorkLease | None:
        """原子领取一条到期任务，通过 version + 唯一 token 防止并发重复领取。"""
        token = uuid4().hex
        try:
            return self._claim_due(client_id, now, kind, token)
        except CommitUncertain:
            # 令牌可能已经写入，但没有线程拿到它；登记后由维护步骤释放，否则该任务再也不会被领取。
            self._lost_claims.append((client_id, token))
            raise

    def release_lost_claims(self) -> None:
        """释放提交结果不确定的领取。这些令牌从未交给工作线程，释放后按数据库中的阶段重新领取。"""
        while self._lost_claims:
            with tx(self.pool) as db:
                db.execute("UPDATE pricing_tasks SET claim_token=NULL, version=version+1 "
                           "WHERE client_id=%s AND claim_token=%s", self._lost_claims[0])
            self._lost_claims.pop(0)

    def _claim_due(self, client_id: str, now: float, kind: str, token: str) -> WorkLease | None:
        with tx(self.pool) as db:
            # 服务崩溃可能留下已受理但尚未安排首次回查的执行记录。
            paused, epoch = ControlStore.read(db)
            row = self.due_row(db, client_id, now, kind, paused, claim=True)
            if row is None:
                return None
            try:
                state = read_state(row)
            except (TypeError, ValueError, KeyError, AttributeError, RecursionError) as exc:
                raise InvalidTask(row) from exc
            updated = db.execute("""
                UPDATE pricing_tasks SET claim_token=%s, version=version+1
                WHERE client_id=%s AND request_id=%s AND stage=%s AND version=%s AND claim_token IS NULL
            """, (token, client_id, state.task.request_id, state.stage, state.version))
            if updated.rowcount != 1:
                return None
            state = replace(state, token=token, version=state.version + 1)
            return WorkLease(state, state.stage, state.version, token, epoch)

    def begin_verify(self, lease: WorkLease, now: float) -> bool:
        """原子校验租约、暂停状态和截止时间后，把回查次数加一并清除恢复标记。"""
        state = lease.state
        with tx(self.pool) as db:
            return db.execute("""
                UPDATE pricing_tasks SET verification_attempts=verification_attempts+1, resume_due=0
                WHERE client_id=%s AND request_id=%s AND stage='VERIFY' AND version=%s AND claim_token=%s
                  AND verification_attempts=%s AND paused_at IS NULL AND verification_deadline>%s
                  AND EXISTS (SELECT 1 FROM executions e WHERE e.client_id=pricing_tasks.client_id
                              AND e.request_id=pricing_tasks.request_id AND e.status IN ('SUBMITTED','UNKNOWN'))
            """, (state.client_id, state.task.request_id, lease.version, lease.token,
                  state.verification_attempts, max(now, self._clock()))).rowcount == 1

    def save_observation(self, executions: ExecutionStore, lease: WorkLease, expected: str, result: ToolResult) -> bool:
        """在租约仍有效且未超时的情况下，把一次回查观测写入执行记录。"""
        state = lease.state
        with tx(self.pool) as db:
            row = self.find(db, state.client_id, state.task.request_id, lock=True)
            if (not row or row["version"] != lease.version or row["claim_token"] != lease.token
                    or row["paused_at"] is not None or self._clock() >= row["verification_deadline"]):
                return False
            return executions._put(db, state.client_id, state.task.request_id,
                                       expected, result["data"]["execution_status"], result, False)

    @staticmethod
    def save_cancelled(db, state: TaskState, outcome: dict, enabled: bool, now: float) -> None:
        """在事务内保存取消结论并递增任务版本，使旧租约立即失效。"""
        owner = state.client_id, state.task.request_id
        changed = db.execute("""
            UPDATE pricing_tasks SET outcome=%s, delivery_status=%s, next_attempt_at=%s,
                version=version+1, claim_token=NULL, paused_at=NULL
            WHERE client_id=%s AND request_id=%s AND version=%s AND stage='PRECHECK'
                AND submission_t0 IS NULL AND outcome='null'
        """, (json.dumps(outcome, ensure_ascii=False), "PENDING" if enabled else "DISABLED",
              now if enabled else None, *owner, state.version))
        if changed.rowcount != 1:
            raise RuntimeError("Task changed during cancellation")
        WorkflowStore.event(db, *owner, now, "OUTCOME", "CANCELLED")

    def save_claim(self, lease: WorkLease, state: TaskState, **kwargs) -> bool:
        """校验租约未被替换后，保存本次领取产生的状态变化。"""
        if (lease.state.client_id != state.client_id or lease.state.task != state.task
                or lease.token != state.token or lease.version != state.version or lease.kind != state.stage):
            return False
        return self.save(state, **kwargs)

    def save(
        self, state: TaskState, *, exhausted: ToolResult | None = None,
        event: tuple[float, str, str, str | None] | None = None, release: bool = False,
        trace: dict[str, object] | None = None, abandoned: bool = False,
    ) -> bool:
        """带版本与 token 条件地保存任务状态；若 P1 重试耗尽则同事务关闭执行记录。

        release=True 时同事务释放未决提交占用的商品。trace 为本次刊登接口错误，写入任务事件。
        abandoned=True 用于隔离任务收尾：已没有执行者，仍占用商品的预查也一并关闭。
        返回 False 表示须重新读取执行记录后再决定。
        """
        with tx(self.pool) as db:
            row = self.find(db, state.client_id, state.task.request_id, lock=True)
            if (row is None or row["version"] != state.version or row["claim_token"] != state.token
                    or row["stage"] != state.stage or read_state(row).task != state.task):
                return False
            if exhausted is not None:
                task, target, fingerprint = state.task.normalized()
                if not ExecutionStore.close_precheck(
                    db, state.client_id, task.request_id, fingerprint, target, exhausted, approval_id=task.approval_id,
                    close_ready=abandoned,
                ):
                    return False
            freed = release and self._release(db, state)
            if freed == "FINAL":
                return False
            cursor = db.execute("""
                UPDATE pricing_tasks SET next_attempt_at = %s, submission_attempts = %s, verification_attempts = %s,
                    fault_version=CASE WHEN (verification_deadline IS NULL AND %s IS NOT NULL)
                                       OR (delivery_status='NOT_READY' AND %s<>'NOT_READY')
                                       THEN 0 ELSE fault_version END,
                    verification_deadline = %s, precheck_observed_at = %s, observation = %s, outcome = %s,
                    delivery_status = %s, delivery_attempts = %s, delivery_http_status = %s,
                    version=version+1, claim_token=NULL
                WHERE client_id = %s AND request_id = %s AND version=%s AND claim_token <=> %s AND stage=%s
            """, (
                state.next_attempt_at, state.submission_attempts, state.verification_attempts,
                state.verification_deadline, state.delivery_status,
                state.verification_deadline, state.precheck_observed_at, json.dumps(state.observation, ensure_ascii=False),
                json.dumps(state.outcome, ensure_ascii=False), state.delivery_status,
                state.delivery_attempts, state.delivery_http_status, state.client_id, state.task.request_id,
                state.version, state.token, state.stage,
            ))
            if cursor.rowcount != 1:
                raise RuntimeError("Missing pricing task during save")
            if self._last_fault(db, state.client_id, state.task.request_id) == "RETRY":
                self.event(db, state.client_id, state.task.request_id, self._clock(), "FAULT", "RESUMED")
            if trace is not None:
                self.event(db, state.client_id, state.task.request_id, self._clock(), "UPSTREAM",
                           str(trace["stage"]), json.dumps(trace, ensure_ascii=False))
            if event is not None:
                self.event(db, state.client_id, state.task.request_id, *event)
            if freed == "RELEASED":
                self.event(db, state.client_id, state.task.request_id, self._clock(), "RELEASE", "RELEASED", "AUTO")
            return True

    @staticmethod
    def _release(db: Tx, state: TaskState) -> str:
        task, _, fingerprint = state.task.normalized()
        return ExecutionStore.release_unresolved(db, state.client_id, task.request_id, fingerprint)
