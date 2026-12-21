import json
import sqlite3
from contextlib import closing, contextmanager
from dataclasses import astuple, dataclass
from datetime import UTC, datetime
from pathlib import Path

from . import approval
from .control_store import SubmissionGuard
from .contract import PricingTask, Target, ToolResult


_ACTIVE = {"PRECHECK", "SUBMITTING", "SUBMITTED", "UNKNOWN"}


@dataclass(frozen=True)
class ExecutionRecord:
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
    result: ToolResult
    event_at: float | None
    known_not_submitted: bool = False


@dataclass(frozen=True)
class Claim:
    kind: str
    record: ExecutionRecord | None = None


def _record(row: sqlite3.Row) -> ExecutionRecord:
    return ExecutionRecord(
        row["client_id"], row["request_id"], row["fingerprint"],
        Target(row["shop"], row["shop_code"], row["seller_sku"],
               row["marketplace"], row["marketplace_id"]),
        row["status"], json.loads(row["result"]), bool(row["retry_precheck"]), row["submission_t0"],
    )


class RequestConflict(ValueError):
    """A valid stored identity belongs to a different owner or request."""


class InvalidStoredRequest(RuntimeError):
    """Do not acknowledge a broker record on inconclusive storage evidence."""


def check_request(db: sqlite3.Connection, client_id: str, request_id: str, fingerprint: str) -> None:
    """Compare both entries under the writer lock, even before the first precheck."""
    stored = None
    for table, field in (("executions", "fingerprint"), ("pricing_tasks", "task")):
        # Standalone stores may not have initialized the other table.
        if not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone():
            continue
        rows = db.execute(f"SELECT client_id, {field} FROM {table} WHERE request_id = ?", (request_id,))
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


def request_conflict(db: sqlite3.Connection, client_id: str, request_id: str, fingerprint: str) -> bool:
    # Preserve the conservative MCP and precheck-closure contract.
    try:
        check_request(db, client_id, request_id, fingerprint)
    except (RequestConflict, InvalidStoredRequest):
        return True
    return False


class ExecutionStore:
    def __init__(self, path: Path):
        self.path = Path(path)
        self.path.parent.mkdir(parents=True, exist_ok=True)
        with closing(self._connect()) as db, db:
            db.executescript("""
                CREATE TABLE IF NOT EXISTS executions (
                    client_id TEXT NOT NULL, request_id TEXT NOT NULL, fingerprint TEXT NOT NULL,
                    shop TEXT NOT NULL, shop_code TEXT NOT NULL, seller_sku TEXT NOT NULL,
                    marketplace TEXT NOT NULL, marketplace_id TEXT NOT NULL,
                    status TEXT NOT NULL, result TEXT NOT NULL, occupied INTEGER NOT NULL,
                    retry_precheck INTEGER NOT NULL, updated_at TEXT NOT NULL,
                    PRIMARY KEY (client_id, request_id)
                );
                CREATE INDEX IF NOT EXISTS executions_request_id ON executions (request_id);
                CREATE UNIQUE INDEX IF NOT EXISTS active_target
                    ON executions (shop_code, seller_sku, marketplace_id) WHERE occupied = 1;
                CREATE TABLE IF NOT EXISTS execution_events (
                    id INTEGER PRIMARY KEY,
                    client_id TEXT NOT NULL, request_id TEXT NOT NULL, status TEXT NOT NULL,
                    result TEXT NOT NULL, event_at TEXT NOT NULL
                );
            """)
            db.execute("BEGIN IMMEDIATE")
            if not any(row[1] == "submission_t0" for row in db.execute("PRAGMA table_info(executions)")):
                db.execute("ALTER TABLE executions ADD COLUMN submission_t0 REAL")
            approval.initialize(db)

    def _connect(self) -> sqlite3.Connection:
        db = sqlite3.connect(self.path, timeout=5)
        db.row_factory = sqlite3.Row
        return db

    @contextmanager
    def serving(self):
        # A separate database holds the process lease without blocking execution records.
        with closing(sqlite3.connect(self.path.with_name(self.path.name + ".owner"), timeout=0)) as owner:
            try:
                owner.execute("BEGIN EXCLUSIVE")
            except sqlite3.OperationalError as exc:
                raise RuntimeError("The pricing database is already in use or unavailable") from exc
            yield

    @staticmethod
    def _find(db: sqlite3.Connection, client_id: str, request_id: str) -> sqlite3.Row | None:
        return db.execute(
            "SELECT * FROM executions WHERE client_id = ? AND request_id = ?",
            (client_id, request_id),
        ).fetchone()

    @staticmethod
    def _audit(db, client_id, request_id, status, result, when):
        db.execute(
            "INSERT INTO execution_events (client_id, request_id, status, result, event_at) "
            "VALUES (?, ?, ?, ?, ?)",
            (client_id, request_id, status, result, when),
        )

    def get(self, client_id: str, request_id: str) -> ExecutionRecord | None:
        with closing(self._connect()) as db:
            row = self._find(db, client_id, request_id)
            return _record(row) if row is not None else None

    def claim(
        self, client_id: str, request_id: str, fingerprint: str, target: Target, initial: ToolResult,
        *, guard: SubmissionGuard | None = None,
    ) -> Claim:
        when = datetime.now(UTC).isoformat()
        payload = json.dumps(initial, ensure_ascii=False)
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if request_conflict(db, client_id, request_id, fingerprint):
                return Claim("conflict")
            row = self._find(db, client_id, request_id)
            record = _record(row) if row is not None else None
            if record and not record.retry_precheck:
                return Claim("replay", record)
            # Check the durable workflow outcome even if execution history is missing.
            # Standalone MCP databases may not have a workflow table.
            if db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='pricing_tasks'").fetchone():
                task = db.execute(
                    "SELECT outcome FROM pricing_tasks WHERE client_id = ? AND request_id = ?",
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
                "SELECT 1 FROM executions WHERE shop_code = ? AND seller_sku = ? "
                "AND marketplace_id = ? AND occupied = 1",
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
                    "INSERT INTO executions VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'PRECHECK', ?, 1, 0, ?, NULL)",
                    (client_id, request_id, fingerprint, *astuple(target), payload, when),
                )
            else:
                db.execute(
                    "UPDATE executions SET result = ?, occupied = 1, retry_precheck = 0, updated_at = ? "
                    "WHERE client_id = ? AND request_id = ?",
                    (payload, when, client_id, request_id),
                )
            self._audit(db, client_id, request_id, "PRECHECK", payload, when)
            return Claim("claimed", _record(self._find(db, client_id, request_id)))

    def listing_hold(self, target: Target, now: float, window: float) -> str | None:
        """Classify the current holder of a listing for a queued waiter.

        ACTIVE: an automatic step still drives the holder to a final status, so wait.
        LOCKED: only a manual action can release it, so the waiter must not wait forever.
        None: the listing was released in the meantime.
        """
        with closing(self._connect()) as db:
            tasks = db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='pricing_tasks'").fetchone()
            rows = db.execute("""
                SELECT client_id, request_id, status, occupied, submission_t0 FROM executions
                WHERE shop_code=? AND seller_sku=? AND marketplace_id=? AND (occupied=1 OR retry_precheck=1)
            """, (target.shop_code, target.seller_sku, target.marketplace_id)).fetchall()
            hold = None
            for row in rows:
                owner = row["client_id"], row["request_id"]
                task = db.execute(
                    "SELECT outcome FROM pricing_tasks WHERE client_id=? AND request_id=?", owner,
                ).fetchone() if tasks else None
                if task is not None:
                    active = task["outcome"] == "null"  # The workflow still owns the holder.
                else:
                    # A direct MCP holder has no background driver beyond its in-flight call
                    # and the caller's verification window.
                    t0 = row["submission_t0"]
                    active = (row["status"] == "SUBMITTING" or (row["status"] == "PRECHECK" and row["occupied"])
                              or (row["status"] in {"SUBMITTED", "UNKNOWN"} and t0 is not None and now < t0 + window))
                if not active:
                    return "LOCKED"
                hold = "ACTIVE"
            return hold

    @staticmethod
    def cancellation_status(db: sqlite3.Connection, client_id: str, task: PricingTask) -> str:
        """Accept only a pristine waiter or a proven precheck under the writer lock."""
        _, target, fingerprint = task.normalized()
        owner = client_id, task.request_id
        if request_conflict(db, *owner, fingerprint) or not task.approval_id.strip():
            return "UNVERIFIED"
        row = ExecutionStore._find(db, *owner)
        ledger = db.execute("SELECT * FROM approval_executions WHERE client_id=? AND request_id=?", owner).fetchone()
        history = db.execute("""
            SELECT count(*), count(*) FILTER (WHERE status<>'PRECHECK')
            FROM execution_events WHERE client_id=? AND request_id=?
        """, owner).fetchone()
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
    def cancel_precheck(db: sqlite3.Connection, client_id: str, task: PricingTask, outcome: dict) -> None:
        """Persist a replayable receipt even when neither entry has started a GET."""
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
            db.execute("INSERT INTO executions VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'CANCELLED', ?, 0, 0, ?, NULL)",
                       (*owner, fingerprint, *astuple(target), payload, when))
            approval.register(db, target, task.approval_id, fingerprint, owner, when, claimed=False)
        else:
            changed = db.execute("""
                UPDATE executions SET status='CANCELLED', result=?, occupied=0, retry_precheck=0, updated_at=?
                WHERE client_id=? AND request_id=? AND status='PRECHECK' AND submission_t0 IS NULL
            """, (payload, when, *owner))
            if changed.rowcount != 1:
                raise RuntimeError("Precheck changed during cancellation")
            approval.record_evidence(db, *owner, "NOT_SENT", "PRECHECK_CANCELLED")
        ExecutionStore._audit(db, *owner, "CANCELLED", payload, when)

    @staticmethod
    def close_precheck(
        db: sqlite3.Connection, client_id: str, request_id: str, fingerprint: str, target: Target, result: ToolResult,
        *, approval_id: str | None = None, close_ready: bool = False,
    ) -> bool:
        """Close only an unclaimed retry, in the same transaction as the workflow outcome."""
        if request_conflict(db, client_id, request_id, fingerprint):
            return False
        when = datetime.now(UTC).isoformat()
        failure = {**result, "retryable": False, "data": {**result["data"], "execution_status": "FAILED"}}
        payload = json.dumps(failure, ensure_ascii=False)
        # A waiter can fail before acquiring the product. Keep its failure replayable
        # without binding the approval to a request that never won a claim.
        never_claimed = ExecutionStore._find(db, client_id, request_id) is None
        changed = db.execute("""
            INSERT INTO executions VALUES (?, ?, ?, ?, ?, ?, ?, ?, 'FAILED', ?, 0, 0, ?, NULL)
            ON CONFLICT(client_id, request_id) DO UPDATE SET
                status = 'FAILED', result = excluded.result, occupied = 0, retry_precheck = 0, updated_at = excluded.updated_at
            WHERE executions.fingerprint = excluded.fingerprint AND executions.status = 'PRECHECK'
                AND ((executions.occupied = 0 AND executions.retry_precheck = 1)
                     OR (? AND executions.occupied = 1 AND executions.submission_t0 IS NULL))
        """, (client_id, request_id, fingerprint, *astuple(target), payload, when, close_ready)).rowcount
        if changed:
            if never_claimed and approval_id:
                approval.register(db, target, approval_id, fingerprint, (client_id, request_id), when, claimed=False)
            else:
                approval.record_evidence(db, client_id, request_id, "NOT_SENT", "PRECHECK_EXHAUSTED")
            ExecutionStore._audit(db, client_id, request_id, "FAILED", payload, when)
        return bool(changed)

    def _put(self, db, client_id, request_id, expected_status, status, result, retry_precheck,
             known_not_submitted=False) -> bool:
        when = datetime.now(UTC).isoformat()
        payload = json.dumps(result, ensure_ascii=False)
        changed = db.execute(
            "UPDATE executions SET status = ?, result = ?, occupied = ?, retry_precheck = ?, updated_at = ? "
            "WHERE client_id = ? AND request_id = ? AND status = ? AND occupied = 1",
            (status, payload, int(status in _ACTIVE and not retry_precheck), int(retry_precheck),
             when, client_id, request_id, expected_status),
        ).rowcount
        if changed:
            stage, evidence = approval.classify(expected_status, status, known_not_submitted)
            approval.record_evidence(db, client_id, request_id, stage, evidence)
            self._audit(db, client_id, request_id, status, payload, when)
        return bool(changed)

    def start_ready(self, client_id, task, guard):
        """Revalidate the stored precheck and consume its marker in the submission transaction."""
        owner = client_id, task.request_id
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if not guard.allows(db, *owner):
                return None
            epoch = db.execute("SELECT post_epoch FROM pricing_tasks WHERE client_id=? AND request_id=?",
                               owner).fetchone()[0]
            if epoch is None:
                return None
            if self.cancellation_status(db, client_id, task) != "PRECHECK":
                raise approval.ApprovalReviewRequired("Missing precheck ownership")
            record = _record(self._find(db, *owner))
            db.execute("UPDATE pricing_tasks SET post_epoch=NULL WHERE client_id=? AND request_id=?", owner)
            if epoch != guard.epoch:
                self._put(db, *owner, "PRECHECK", "PRECHECK", record.result, True)
                return None
            preview = {**record.result, "data": {**record.result["data"], "execution_status": "SUBMITTING"}}
            if not self._put(db, *owner, "PRECHECK", "SUBMITTING", preview, False):
                raise RuntimeError("Precheck lost ownership")
            return preview

    def save_receipt(self, client_id: str, request_id: str, receipt: SubmissionReceipt) -> bool:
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
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            if guard is not None and not guard.allows(db, client_id, request_id):
                # Discard even terminal results from an obsolete precheck. Keep the
                # original approval and release occupancy without consuming a retry.
                row = self._find(db, client_id, request_id)
                if row and row["status"] == "PRECHECK":
                    self._put(db, client_id, request_id, "PRECHECK", "PRECHECK", _record(row).result, True)
                return False
            saved = self._put(db, client_id, request_id, expected_status, status, result, retry_precheck,
                              known_not_submitted)
            if saved and ready_at is not None:
                # The price snapshot is in executions.result. Release the step, not the product.
                db.execute("""UPDATE pricing_tasks SET post_epoch=?, ready_at=?, fault_version=0, claim_token=NULL,
                              version=version+1, next_attempt_at=? WHERE client_id=? AND request_id=?""",
                           (guard.epoch, ready_at, ready_at, client_id, request_id))
            if saved and event_at is not None:
                db.execute("""UPDATE executions SET submission_t0=?
                              WHERE client_id=? AND request_id=? AND submission_t0 IS NULL""",
                           (event_at, client_id, request_id))
                if any(r[1] == "submission_t0" for r in db.execute("PRAGMA table_info(pricing_tasks)")):
                    db.execute("""UPDATE pricing_tasks SET submission_t0=?
                                  WHERE client_id=? AND request_id=? AND submission_t0 IS NULL""",
                               (event_at, client_id, request_id))
            return saved

    def recover_on_start(self) -> None:
        with closing(self._connect()) as db, db:
            db.execute("BEGIN IMMEDIATE")
            rows = db.execute(
                "SELECT * FROM executions WHERE occupied = 1 AND status IN ('PRECHECK', 'SUBMITTING')",
            ).fetchall()
            has_tasks = db.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='pricing_tasks'"
            ).fetchone()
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
                if was_submitting and has_tasks:
                    # Older workers started the P3 clock while P2 was still in flight.
                    db.execute("""
                        UPDATE pricing_tasks SET verification_deadline=NULL
                        WHERE client_id=? AND request_id=? AND delivery_status='NOT_READY'
                          AND verification_attempts=0 AND verification_deadline IS NOT NULL
                    """, (record.client_id, record.request_id))
            # Only startup under the serving lock can reclaim interrupted steps.
            # Execution recovery above retains occupancy for ambiguous submissions.
            if has_tasks and any(r[1] == "claim_token" for r in db.execute("PRAGMA table_info(pricing_tasks)")):
                if any(r[1] == "post_epoch" for r in db.execute("PRAGMA table_info(pricing_tasks)")):
                    db.execute("UPDATE pricing_tasks SET post_epoch=NULL WHERE post_epoch IS NOT NULL")
                db.execute("""UPDATE pricing_tasks SET claim_token=NULL, version=version+1
                              WHERE claim_token IS NOT NULL""")
