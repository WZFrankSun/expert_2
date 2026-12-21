import json
import sqlite3
from collections.abc import Callable
from contextlib import closing
from dataclasses import asdict, dataclass, field, replace
from pathlib import Path
from time import time
from uuid import uuid4

from .contract import PricingTask, ToolResult
from .control_store import ControlStore
from .verification import effective_deadline, pause_delta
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


def read_state(row: sqlite3.Row) -> TaskState:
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
    """异步任务及其事件、健康心跳的 SQLite 适配层。"""

    def __init__(self, path: Path, *, clock: Callable[[], float] = time):
        """初始化任务表和索引，按需补齐历史库新增列及租约失效触发器。"""
        self.path = path
        self._clock = clock
        with closing(self.connect()) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS pricing_tasks (
                    client_id TEXT NOT NULL,
                    request_id TEXT NOT NULL,
                    task TEXT NOT NULL,
                    next_attempt_at REAL,
                    submission_attempts INTEGER NOT NULL DEFAULT 0,
                    verification_attempts INTEGER NOT NULL DEFAULT 0,
                    verification_deadline REAL,
                    precheck_observed_at TEXT,
                    observation TEXT NOT NULL DEFAULT 'null',
                    outcome TEXT NOT NULL DEFAULT 'null',
                    delivery_status TEXT NOT NULL DEFAULT 'NOT_READY',
                    delivery_attempts INTEGER NOT NULL DEFAULT 0,
                    delivery_http_status INTEGER,
                    PRIMARY KEY (client_id, request_id)
                );
                CREATE INDEX IF NOT EXISTS pricing_tasks_request_id ON pricing_tasks (request_id);
                CREATE INDEX IF NOT EXISTS due_pricing_tasks
                    ON pricing_tasks (client_id, next_attempt_at) WHERE next_attempt_at IS NOT NULL;
                CREATE TABLE IF NOT EXISTS workflow_events (
                    id INTEGER PRIMARY KEY, client_id TEXT NOT NULL, request_id TEXT NOT NULL,
                    kind TEXT NOT NULL, status TEXT NOT NULL, detail TEXT, actor TEXT, event_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS workflow_event_lookup
                    ON workflow_events (client_id, request_id, kind, id);
                CREATE TABLE IF NOT EXISTS workflow_health (
                    client_id TEXT PRIMARY KEY, status TEXT NOT NULL, heartbeat_at REAL NOT NULL,
                    last_progress_at REAL, consecutive_errors INTEGER NOT NULL
                );
            """)
            db.execute("BEGIN IMMEDIATE")
            ControlStore.initialize(db)
            columns = {r["name"] for r in db.execute("PRAGMA table_xinfo(pricing_tasks)")}
            additions = {
                "version": "INTEGER NOT NULL DEFAULT 0",
                "claim_token": "TEXT",
                "submission_t0": "REAL",
                "paused_at": "REAL",
                "total_paused": "REAL NOT NULL DEFAULT 0",
                "fault_version": "INTEGER NOT NULL DEFAULT 0",
                "fault_active": "INTEGER NOT NULL DEFAULT 0",
                "pause_cursor": "REAL",
                "remaining_seconds": "REAL",
                "resume_due": "INTEGER NOT NULL DEFAULT 0",
                "ready_at": "REAL",
                "post_epoch": "INTEGER",
                "paused_seconds": "REAL NOT NULL DEFAULT 0",
                "stage": """TEXT GENERATED ALWAYS AS (CASE
                    WHEN delivery_status <> 'NOT_READY' THEN 'DELIVERY'
                    WHEN verification_deadline IS NOT NULL THEN 'VERIFY'
                    ELSE 'PRECHECK' END) VIRTUAL""",
            }
            for name, definition in additions.items():
                if name not in columns:
                    db.execute(f"ALTER TABLE pricing_tasks ADD COLUMN {name} {definition}")
            db.execute("""CREATE INDEX IF NOT EXISTS available_steps
                          ON pricing_tasks(client_id, stage, next_attempt_at, request_id)
                          WHERE claim_token IS NULL AND next_attempt_at IS NOT NULL""")
            # 管理命令、故障恢复等非租约更新通过该触发器让旧租约失效；
            # 保存回执只追加不可变元数据，不替换当前持有者。
            previous = db.execute("""SELECT sql FROM sqlite_master WHERE type='trigger'
                                     AND name='invalidate_work_claim'""").fetchone()
            if previous and "submission_t0" in previous[0]:
                db.execute("DROP TRIGGER invalidate_work_claim")
            db.execute("""CREATE TRIGGER IF NOT EXISTS invalidate_work_claim
                AFTER UPDATE OF task, next_attempt_at, delivery_status, outcome, verification_deadline,
                                paused_at, paused_seconds ON pricing_tasks
                WHEN NEW.version=OLD.version
                BEGIN
                    UPDATE pricing_tasks SET version=version+1, claim_token=NULL
                    WHERE client_id=NEW.client_id AND request_id=NEW.request_id;
                END""")

    def connect(self) -> sqlite3.Connection:
        """打开连接并启用 sqlite3.Row 行访问。"""
        db = sqlite3.connect(self.path, timeout=5)
        db.row_factory = sqlite3.Row
        return db

    @staticmethod
    def event(db, client_id, request_id, now, kind, status, detail=None, actor=None):
        """写入一条工作流审计事件。"""
        db.execute("""
            INSERT INTO workflow_events (client_id, request_id, event_at, kind, status, detail, actor)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (client_id, request_id, now, kind, status, detail, actor))

    def heartbeat(self, client_id: str, now: float, status: str, progress: float | None, errors: int) -> None:
        """更新工作流健康心跳；保留最近一次成功处理时间。"""
        with closing(self.connect()) as db, db:
            db.execute("""
                INSERT INTO workflow_health VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(client_id) DO UPDATE SET status = excluded.status, heartbeat_at = excluded.heartbeat_at,
                    last_progress_at = COALESCE(excluded.last_progress_at, workflow_health.last_progress_at),
                    consecutive_errors = excluded.consecutive_errors
            """, (client_id, status, now, progress, errors))

    @staticmethod
    def _resume_state(row: sqlite3.Row, now: float, timeout: float) -> TaskState | None:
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

    def resume_storage_faults(self, client_id: str, now: float, timeout: float) -> None:
        """恢复最近一次持久化阶段，不重放已经完成的提交。"""
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute("""
                SELECT t.*, e.fingerprint, e.result, e.status, e.occupied, e.submission_t0 AS execution_t0
                FROM pricing_tasks t LEFT JOIN executions e USING(client_id, request_id)
                JOIN workflow_events f ON f.id = (
                    SELECT max(id) FROM workflow_events w WHERE w.client_id=t.client_id
                    AND w.request_id=t.request_id AND w.kind='FAULT')
                WHERE t.client_id=? AND t.next_attempt_at IS NULL
                  AND t.delivery_status IN ('NOT_READY','PENDING','RESEND_PENDING')
                  AND f.status='ISOLATED' AND f.detail='OperationalError'
            """, (client_id,)).fetchall()
            for row in rows:
                try:
                    state = self._resume_state(row, now, timeout)
                except (KeyError, TypeError, ValueError, AttributeError, RecursionError):
                    continue
                if state is None:
                    continue
                db.execute("""
                    UPDATE pricing_tasks SET next_attempt_at=?, verification_deadline=?, precheck_observed_at=?
                    WHERE client_id=? AND request_id=?
                """, (now, state.verification_deadline, state.precheck_observed_at, client_id, state.task.request_id))
                self.event(db, client_id, state.task.request_id, now, "FAULT", "RESUMED")

    def fault(self, client_id: str, request_id: str, now: float, error: str, delays: tuple[float, ...], *, transient: bool,
        version: int, token: str | None,
    ) -> str:
        """记录任务执行异常并决定退避重试还是隔离；不解析可能损坏的任务载荷。"""
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = self.find(db, client_id, request_id)
            if row is None or row["version"] != version or row["claim_token"] != token:
                return "STALE"
            count = db.execute("""
                SELECT count(*) FROM workflow_events WHERE client_id=?1 AND request_id=?2
                    AND kind='FAULT' AND status='RETRY' AND id > coalesce((
                        SELECT max(id) FROM workflow_events WHERE client_id=?1 AND request_id=?2
                            AND kind='FAULT' AND status='RESUMED'
                    ), 0)
            """, (client_id, request_id)).fetchone()[0]
            # P2 客户端异常可能在 P3 计划建立前就留下 UNKNOWN；这种情况按 request_id 恢复，
            # 故障处理本身绝不解析执行记录 JSON。
            readback = db.execute("""
                SELECT 1 FROM executions e JOIN pricing_tasks t USING(client_id, request_id)
                WHERE e.client_id=? AND e.request_id=? AND e.status IN ('UNKNOWN','SUBMITTED')
                    AND t.verification_deadline IS NULL AND t.delivery_status='NOT_READY'
            """, (client_id, request_id)).fetchone()
            due = now + delays[count] if (transient or readback) and count < len(delays) else None
            status = "RETRY" if due is not None else "ISOLATED"
            db.execute("UPDATE pricing_tasks SET next_attempt_at=? WHERE client_id=? AND request_id=?",
                       (due, client_id, request_id))
            self.event(db, client_id, request_id, now, "FAULT", status, error)
            return status

    @staticmethod
    def find(db: sqlite3.Connection, client_id: str, request_id: str) -> sqlite3.Row | None:
        """按 (client_id, request_id) 查询任务原始行。"""
        return db.execute(
            "SELECT * FROM pricing_tasks WHERE client_id = ? AND request_id = ?",
            (client_id, request_id),
        ).fetchone()

    def get(self, client_id: str, request_id: str) -> TaskState | None:
        """读取并解码单条任务状态。"""
        with closing(self.connect()) as db:
            row = self.find(db, client_id, request_id)
            return read_state(row) if row is not None else None

    def enqueue(self, client_id: str, task: PricingTask, now: float) -> TaskState:
        """幂等入队：同编号同参数不重复插入，参数冲突时由 check_request 拒绝。"""
        task, _, fingerprint = task.normalized()
        payload = json.dumps(asdict(task), ensure_ascii=False)
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            check_request(db, client_id, task.request_id, fingerprint)
            inserted = db.execute("""
                INSERT INTO pricing_tasks (client_id, request_id, task, next_attempt_at, submission_t0)
                VALUES (?1, ?2, ?3, ?4, (SELECT submission_t0 FROM executions WHERE client_id=?1 AND request_id=?2))
                ON CONFLICT (client_id, request_id) DO NOTHING
            """, (client_id, task.request_id, payload, now))
            if inserted.rowcount:
                self.event(db, client_id, task.request_id, now, "ENQUEUE", "QUEUED")
            row = self.find(db, client_id, task.request_id)
            if row is None:
                raise RuntimeError("调价任务未写入持久存储")
            return replace(read_state(row), newly_enqueued=inserted.rowcount == 1)

    @staticmethod
    def due_row(db: sqlite3.Connection, client_id: str, now: float, kind: str,
                paused: bool = False) -> sqlite3.Row | None:
        """按阶段和下一次执行时间选出下一条可领取任务，并处理全局暂停。"""
        if kind not in {"ANY", "BUSINESS", "PRECHECK", "VERIFY", "DELIVERY", "NEW", "POST", "EXPIRED"}:
            raise ValueError("Invalid work stage")
        return db.execute("""
            SELECT * FROM pricing_tasks WHERE client_id=? AND next_attempt_at<=?
              AND claim_token IS NULL AND paused_at IS NULL
              AND (?3='ANY' OR (?3='BUSINESS' AND stage<>'DELIVERY') OR stage=?3
                   OR (?3='NEW' AND stage='PRECHECK' AND post_epoch IS NULL)
                   OR (?3='POST' AND stage='PRECHECK' AND post_epoch IS NOT NULL)
                   OR (?3='EXPIRED' AND stage='VERIFY' AND verification_deadline<=?2))
              AND (NOT ? OR stage<>'PRECHECK' OR EXISTS (
                  SELECT 1 FROM executions e WHERE e.client_id=pricing_tasks.client_id
                    AND e.request_id=pricing_tasks.request_id AND e.status<>'PRECHECK'
              ))
            ORDER BY CASE WHEN stage='VERIFY' AND verification_deadline<=?2+1 THEN verification_deadline END
                     ASC NULLS LAST, next_attempt_at, request_id LIMIT 1
        """, (client_id, now, kind, paused)).fetchone()

    def reconcile_pauses(self, client_id: str, now: float) -> int:
        """每个未领取步骤只计算一次暂停影响；已领取的步骤保留租约直到回写。"""
        version, intervals = self.faults.pause_history()
        if not intervals:
            return 0
        changed = 0
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute("""
                SELECT t.*, e.status AS execution, e.result AS receipt, e.submission_t0 AS receipt_at,
                    (SELECT min(event_at) FROM workflow_events w WHERE w.client_id=t.client_id
                      AND w.request_id=t.request_id AND w.kind='ENQUEUE') AS created,
                    (SELECT min(event_at) FROM workflow_events w WHERE w.client_id=t.client_id
                      AND w.request_id=t.request_id AND w.kind='OUTCOME') AS finished
                FROM pricing_tasks t LEFT JOIN executions e USING(client_id, request_id)
                WHERE t.client_id=? AND t.claim_token IS NULL AND t.next_attempt_at IS NOT NULL
                  AND (t.fault_version<? OR t.fault_active=1)
            """, (client_id, version)).fetchall()
            for row in rows:
                try:
                    state = read_state(row)
                except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
                    continue  # 无法解码的载荷交给通用的无效任务隔离逻辑处理。
                changed += self._account(db, row, state, now, version, intervals)
        return changed

    def _account(self, db, row, state, now, version, intervals):
        """按故障暂停区间累计任务被暂停的时长，并顺延回查截止时间。"""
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
            if remaining and state.verification_attempts < policy.verification_attempts:
                if window or row["paused_at"] is not None:
                    immediate = True
                    due = now
            else:
                due = now
        # POST 和 RESULT 必须保持可领取，才能让故障控制器执行唯一的真实探针。
        frozen = active if verifying or (state.outcome is None and state.post_epoch is None) else None
        db.execute("""UPDATE pricing_tasks SET total_paused=?, paused_seconds=?, paused_at=?, pause_cursor=?,
                   fault_version=?, fault_active=?, remaining_seconds=?, resume_due=?, next_attempt_at=?,
                   verification_deadline=coalesce(?,verification_deadline), submission_t0=coalesce(submission_t0,?)
                   WHERE client_id=? AND request_id=?""",
                   (total, paused, frozen, now, version, active is not None, remaining, immediate, due, deadline,
                    t0, state.client_id, state.task.request_id))
        if total >= policy.fault_max_pause and not state.outcome:
            self._pause_limit(db, row, state, now)
        return 1

    def _pause_limit(self, db, row, state, now):
        """暂停总时长达到上限时，把未完成任务转为 UNKNOWN/FAILED 并安排回传。"""
        task, target, fingerprint = state.task.normalized()
        owner = state.client_id, task.request_id
        if row["execution"] in _FINAL_RESULTS:
            return
        submitted = row["execution"] in {"SUBMITTING", "SUBMITTED", "UNKNOWN"} or state.submission_t0 is not None
        status = "UNKNOWN" if submitted else "FAILED"
        message = "系统暂停超限，提交结果待核实" if submitted else "系统暂停超限，需重新确认"
        data = json.loads(row["receipt"])["data"] if row["receipt"] else {"request_id": task.request_id}
        result = dict(ok=False, retryable=False, code="SYSTEM_PAUSE_LIMIT", message=message, data=data)
        if not submitted and not ExecutionStore.close_precheck(
                db, *owner, fingerprint, target, result, approval_id=task.approval_id,
                close_ready=state.post_epoch is not None):
            return  # 单独的 MCP 持有者仍在执行自己的预查，不能在这里关闭它。
        outcome = dict(request_id=task.request_id, shop=task.shop, seller_sku=task.seller_sku,
                       marketplace=task.marketplace, old_price=data.get("old_price"), target_price=task.new_price,
                       currency=data.get("currency"), actual_price=None, actual_currency=None, checked_at=None,
                       amazon_submission_id=data.get("amazon_submission_id"), status=status,
                       code=result["code"], message=message)
        outcome.update(state.observation or {})
        db.execute("""UPDATE pricing_tasks SET outcome=?, delivery_status=?, next_attempt_at=?, paused_at=NULL,
                      fault_active=0, resume_due=0, post_epoch=NULL WHERE client_id=? AND request_id=?""",
                   (json.dumps(outcome, ensure_ascii=False), "PENDING" if self.callback_enabled else "DISABLED",
                    now if self.callback_enabled else None, *owner))
        self.event(db, *owner, now, "PAUSE_LIMIT", status, result["code"])
        self.event(db, *owner, now, "OUTCOME", status)

    def probe_target(self, access):
        """只选择真实且已授权的 Listing 作为只读恢复探针目标。"""
        with closing(self.connect()) as db:
            for row in db.execute("SELECT task FROM pricing_tasks WHERE client_id=? ORDER BY rowid DESC",
                                  (access.client_id,)):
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
        with closing(self.connect()) as db:
            paused, _ = ControlStore.read(db)
            heads = {}
            for kind in kinds:
                row = self.due_row(db, client_id, now, kind, paused)
                if row is not None:
                    heads[kind] = row["next_attempt_at"], row["verification_deadline"]
            return heads

    def claim_due(self, client_id: str, now: float, kind: str) -> WorkLease | None:
        """原子领取一条到期任务，通过 version + 唯一 token 防止并发重复领取。"""
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            # 服务崩溃可能留下已受理但尚未安排首次回查的执行记录。
            paused, epoch = ControlStore.read(db)
            row = self.due_row(db, client_id, now, kind, paused)
            if row is None:
                return None
            try:
                state = read_state(row)
            except (TypeError, ValueError, KeyError, AttributeError, RecursionError) as exc:
                raise InvalidTask(row) from exc
            token = uuid4().hex
            updated = db.execute("""
                UPDATE pricing_tasks SET claim_token=?, version=version+1
                WHERE client_id=? AND request_id=? AND stage=? AND version=? AND claim_token IS NULL
            """, (token, client_id, state.task.request_id, state.stage, state.version))
            if updated.rowcount != 1:
                return None
            state = replace(state, token=token, version=state.version + 1)
            return WorkLease(state, state.stage, state.version, token, epoch)

    def begin_verify(self, lease: WorkLease, now: float) -> bool:
        """原子校验租约、暂停状态和截止时间后，把回查次数加一并清除恢复标记。"""
        state = lease.state
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            return db.execute("""
                UPDATE pricing_tasks SET verification_attempts=verification_attempts+1, resume_due=0
                WHERE client_id=? AND request_id=? AND stage='VERIFY' AND version=? AND claim_token=?
                  AND verification_attempts=? AND paused_at IS NULL AND verification_deadline>?
                  AND EXISTS (SELECT 1 FROM executions e WHERE e.client_id=pricing_tasks.client_id
                              AND e.request_id=pricing_tasks.request_id AND e.status IN ('SUBMITTED','UNKNOWN'))
            """, (state.client_id, state.task.request_id, lease.version, lease.token,
                  state.verification_attempts, max(now, self._clock()))).rowcount == 1

    def save_observation(self, executions: ExecutionStore, lease: WorkLease, expected: str, result: ToolResult) -> bool:
        """在租约仍有效且未超时的情况下，把一次回查观测写入执行记录。"""
        state = lease.state
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = self.find(db, state.client_id, state.task.request_id)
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
            UPDATE pricing_tasks SET outcome=?, delivery_status=?, next_attempt_at=?,
                version=version+1, claim_token=NULL, paused_at=NULL
            WHERE client_id=? AND request_id=? AND version=? AND stage='PRECHECK'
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
        event: tuple[float, str, str, str | None] | None = None,
    ) -> bool:
        """带版本与 token 条件地保存任务状态；若 P1 重试耗尽则同事务关闭执行记录。"""
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            row = self.find(db, state.client_id, state.task.request_id)
            if (row is None or row["version"] != state.version or row["claim_token"] != state.token
                    or row["stage"] != state.stage or read_state(row).task != state.task):
                return False
            if exhausted is not None:
                task, target, fingerprint = state.task.normalized()
                if not ExecutionStore.close_precheck(
                    db, state.client_id, task.request_id, fingerprint, target, exhausted, approval_id=task.approval_id,
                ):
                    return False
            cursor = db.execute("""
                UPDATE pricing_tasks SET next_attempt_at = ?, submission_attempts = ?, verification_attempts = ?,
                    fault_version=CASE WHEN (verification_deadline IS NULL AND ? IS NOT NULL)
                                       OR (delivery_status='NOT_READY' AND ?<>'NOT_READY')
                                       THEN 0 ELSE fault_version END,
                    verification_deadline = ?, precheck_observed_at = ?, observation = ?, outcome = ?,
                    delivery_status = ?, delivery_attempts = ?, delivery_http_status = ?,
                    version=version+1, claim_token=NULL
                WHERE client_id = ? AND request_id = ? AND version=? AND claim_token IS ? AND stage=?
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
            last = db.execute("""
                SELECT status FROM workflow_events
                WHERE client_id=? AND request_id=? AND kind='FAULT' ORDER BY id DESC LIMIT 1
            """, (state.client_id, state.task.request_id)).fetchone()
            if last and last["status"] == "RETRY":
                self.event(db, state.client_id, state.task.request_id, self._clock(), "FAULT", "RESUMED")
            if event is not None:
                self.event(db, state.client_id, state.task.request_id, *event)
            return True
