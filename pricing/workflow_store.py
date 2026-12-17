import json
import sqlite3
from collections.abc import Callable
from contextlib import closing
from dataclasses import asdict, dataclass, replace
from pathlib import Path
from time import time

from .contract import Target, ToolResult, format_money, parse_amount, request_fingerprint, resolve_target
from .store import ExecutionStore


_FINAL_RESULTS = {"CONFIRMED", "NO_CHANGE", "FAILED", "REJECTED"}


@dataclass(frozen=True, kw_only=True)
class PricingTask:
    request_id: str
    shop: str
    seller_sku: str
    marketplace: str
    approval_id: str
    operator_id: str
    new_price: str
    expected_current_price: str | None = None
    reason: str | None = None

    def normalized(self) -> tuple["PricingTask", Target, str]:
        target = resolve_target(self.shop, self.seller_sku, self.marketplace)
        price = parse_amount(self.new_price)
        expected = parse_amount(self.expected_current_price) if self.expected_current_price is not None else None
        task = replace(
            self, marketplace=target.marketplace, new_price=format_money(price),
            expected_current_price=format_money(expected) if expected is not None else None,
        )
        return task, target, request_fingerprint(target, self.approval_id, self.operator_id, price, expected, self.reason)


@dataclass(frozen=True)
class TaskState:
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


def read_state(row: sqlite3.Row) -> TaskState:
    state = TaskState(
        row["client_id"], PricingTask(**json.loads(row["task"])), row["next_attempt_at"],
        row["submission_attempts"], row["verification_attempts"], row["verification_deadline"],
        row["precheck_observed_at"], json.loads(row["observation"]), json.loads(row["outcome"]),
        row["delivery_status"], row["delivery_attempts"], row["delivery_http_status"],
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
    def __init__(self, path: Path, *, clock: Callable[[], float] = time):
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

    def connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, timeout=5)
        db.row_factory = sqlite3.Row
        return db

    @staticmethod
    def event(db, client_id, request_id, now, kind, status, detail=None, actor=None):
        db.execute("""
            INSERT INTO workflow_events (client_id, request_id, event_at, kind, status, detail, actor)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        """, (client_id, request_id, now, kind, status, detail, actor))

    def heartbeat(self, client_id: str, now: float, status: str, progress: float | None, errors: int) -> None:
        with closing(self.connect()) as db, db:
            db.execute("""
                INSERT INTO workflow_health VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(client_id) DO UPDATE SET status = excluded.status, heartbeat_at = excluded.heartbeat_at,
                    last_progress_at = COALESCE(excluded.last_progress_at, workflow_health.last_progress_at),
                    consecutive_errors = excluded.consecutive_errors
            """, (client_id, status, now, progress, errors))

    @staticmethod
    def _resume_state(row: sqlite3.Row, now: float, timeout: float) -> TaskState | None:
        state = read_state(row)
        if state.outcome is not None:
            # A manual review may have changed the execution since the original callback.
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
            # Rejoin the owner via the idempotent claim, without starting the P3 clock.
            return state
        if status in {"SUBMITTED", "UNKNOWN"}:
            if not row["occupied"] or not isinstance(data.get("observed_at"), str):
                return None
        elif status not in _FINAL_RESULTS:
            return None
        if state.verification_deadline is not None:
            return state
        # _verify consumes terminal receipts before checking the P3 budget.
        observed = data.get("observed_at")
        return replace(state, verification_deadline=now + timeout,
                       precheck_observed_at=observed if isinstance(observed, str) else None)

    def resume_storage_faults(self, client_id: str, now: float, timeout: float) -> None:
        """Recover the last durable stage without replaying a completed submission."""
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute("""
                SELECT t.*, e.fingerprint, e.result, e.status, e.occupied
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

    def fault(
        self, client_id: str, request_id: str, now: float, error: str, delays: tuple[float, ...], *, transient: bool,
    ) -> str:
        """Do not decode a possibly corrupt task or touch its payload or execution claim."""
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            count = db.execute("""
                SELECT count(*) FROM workflow_events WHERE client_id=?1 AND request_id=?2
                    AND kind='FAULT' AND status='RETRY' AND id > coalesce((
                        SELECT max(id) FROM workflow_events WHERE client_id=?1 AND request_id=?2
                            AND kind='FAULT' AND status='RESUMED'
                    ), 0)
            """, (client_id, request_id)).fetchone()[0]
            # A P2 client error can leave UNKNOWN before a P3 schedule exists. Resume by
            # request ID, never decode the execution JSON in the fault handler itself.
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
        return db.execute(
            "SELECT * FROM pricing_tasks WHERE client_id = ? AND request_id = ?",
            (client_id, request_id),
        ).fetchone()

    def get(self, client_id: str, request_id: str) -> TaskState | None:
        with closing(self.connect()) as db:
            row = self.find(db, client_id, request_id)
            return read_state(row) if row is not None else None

    def enqueue(self, client_id: str, task: PricingTask, now: float) -> TaskState:
        task, _, fingerprint = task.normalized()
        payload = json.dumps(asdict(task), ensure_ascii=False)
        with closing(self.connect()) as db, db:
            inserted = db.execute("""
                INSERT INTO pricing_tasks (client_id, request_id, task, next_attempt_at) VALUES (?, ?, ?, ?)
                ON CONFLICT (client_id, request_id) DO NOTHING
            """, (client_id, task.request_id, payload, now))
            if inserted.rowcount:
                self.event(db, client_id, task.request_id, now, "ENQUEUE", "QUEUED")
            row = self.find(db, client_id, task.request_id)
            if row is None:
                raise RuntimeError("调价任务未写入持久存储")
            state = read_state(row)
            _, _, stored_fingerprint = state.task.normalized()
            if stored_fingerprint != fingerprint:
                raise ValueError("请求编号已用于其他调价任务参数")
            return state

    def due_row(self, client_id: str, now: float, *, deliver: bool = True) -> sqlite3.Row | None:
        with closing(self.connect()) as db:
            return db.execute("""
                SELECT * FROM pricing_tasks WHERE client_id = ? AND next_attempt_at <= ?
                  AND (? OR delivery_status = 'NOT_READY')
                ORDER BY next_attempt_at, request_id LIMIT 1
            """, (client_id, now, deliver)).fetchone()

    def save(
        self, state: TaskState, *, exhausted: ToolResult | None = None,
        event: tuple[float, str, str, str | None] | None = None,
        reservation: bool = False,
    ) -> bool:
        with closing(self.connect()) as db, db:
            if exhausted is not None:
                db.execute("BEGIN IMMEDIATE")
                task, target, fingerprint = state.task.normalized()
                if not ExecutionStore.close_precheck(
                    db, state.client_id, task.request_id, fingerprint, target, exhausted,
                ):
                    return False
            cursor = db.execute("""
                UPDATE pricing_tasks SET next_attempt_at = ?, submission_attempts = ?, verification_attempts = ?,
                    verification_deadline = ?, precheck_observed_at = ?, observation = ?, outcome = ?,
                    delivery_status = ?, delivery_attempts = ?, delivery_http_status = ?
                WHERE client_id = ? AND request_id = ?
            """, (
                state.next_attempt_at, state.submission_attempts, state.verification_attempts,
                state.verification_deadline, state.precheck_observed_at, json.dumps(state.observation, ensure_ascii=False),
                json.dumps(state.outcome, ensure_ascii=False), state.delivery_status,
                state.delivery_attempts, state.delivery_http_status, state.client_id, state.task.request_id,
            ))
            if cursor.rowcount != 1:
                raise RuntimeError("Missing pricing task during save")
            # Reserving a P3 attempt is not a successful step: its HTTP read or
            # final save may still fail. Preserve the fault budget until then.
            if not reservation:
                last = db.execute("""
                    SELECT status FROM workflow_events
                    WHERE client_id=? AND request_id=? AND kind='FAULT' ORDER BY id DESC LIMIT 1
                """, (state.client_id, state.task.request_id)).fetchone()
                if last and last["status"] == "RETRY":
                    self.event(db, state.client_id, state.task.request_id, self._clock(), "FAULT", "RESUMED")
            if event is not None:
                self.event(db, state.client_id, state.task.request_id, *event)
            return True
