import json
import sqlite3
from contextlib import closing
from dataclasses import asdict, dataclass, replace
from pathlib import Path

from .contract import Target, ToolResult, format_money, parse_amount, request_fingerprint, resolve_target
from .store import ExecutionStore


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
    def __init__(self, path: Path):
        self.path = path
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

    def fault(
        self, client_id: str, request_id: str, now: float, error: str, delays: tuple[float, ...], *, transient: bool,
    ) -> str:
        """Do not decode a possibly corrupt task or touch its payload or execution claim."""
        with closing(self.connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            count = db.execute("""
                SELECT count(*) FROM workflow_events WHERE client_id=? AND request_id=? AND kind='FAULT'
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
            if event is not None:
                self.event(db, state.client_id, state.task.request_id, *event)
            return True
