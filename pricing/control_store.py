"""Service-wide manual control. The last audit entry is the current state."""

import json
import sqlite3
from contextlib import closing
from dataclasses import dataclass
from pathlib import Path
from time import time

from .outcomes import build_cancelled


class ControlStore:
    def __init__(self, path: Path, *, clock=time, callback_enabled=False, allowed=None):
        self.clock = clock
        self.callback_enabled = callback_enabled
        self.allowed = allowed if allowed is not None else lambda shop, market: True
        self.path = path
        with closing(sqlite3.connect(path)) as db:
            self.initialize(db)

    @staticmethod
    def initialize(db: sqlite3.Connection) -> None:
        db.execute("""CREATE TABLE IF NOT EXISTS workflow_controls (
            id INTEGER PRIMARY KEY, paused INTEGER NOT NULL, epoch INTEGER NOT NULL,
            actor TEXT NOT NULL, event_at REAL NOT NULL
        )""")

    @staticmethod
    def read(db: sqlite3.Connection) -> tuple[bool, int]:
        row = db.execute("SELECT paused, epoch FROM workflow_controls ORDER BY id DESC LIMIT 1").fetchone()
        return (bool(row[0]), row[1]) if row else (False, 0)

    def current(self) -> tuple[bool, int]:
        with closing(sqlite3.connect(self.path)) as db:
            return self.read(db)

    def set_paused(self, paused: bool, actor: str) -> int:
        if type(paused) is not bool or not actor.strip() or len(actor) > 128 or not actor.isprintable():
            raise ValueError("A boolean pause state and printable operator are required")
        with closing(sqlite3.connect(self.path)) as db, db:
            db.execute("BEGIN IMMEDIATE")
            previous, epoch = self.read(db)
            epoch += int(previous != paused)
            db.execute("INSERT INTO workflow_controls(paused, epoch, actor, event_at) VALUES (?, ?, ?, ?)",
                       (paused, epoch, actor.strip(), time()))
            return epoch

    def cancel_one(self, client_id: str, request_id: str, actor: str, reason: str) -> dict:
        from .workflow_store import WorkflowStore

        owner = client_id, request_id
        error = {"request_id": request_id, "operation_result": "STORAGE_ERROR", "code": "STORAGE_ERROR",
                 "previous_status": None, "cancelled_at": None}
        try:
            with closing(sqlite3.connect(self.path)) as db, db:
                db.row_factory = sqlite3.Row
                db.execute("BEGIN IMMEDIATE")
                now = self.clock()
                row = WorkflowStore.find(db, *owner)
                state, previous, code = self._candidate(db, row)
                result = "REFUSED"
                cancelled_at = None
                if code == "ALREADY_CANCELLED":
                    result = code
                    cancelled_at = state.outcome.get("cancelled_at")
                elif code == "CANCELLED":
                    from .store import ExecutionStore

                    outcome = build_cancelled(state, actor, reason, now)
                    ExecutionStore.cancel_precheck(db, client_id, state.task, outcome)
                    WorkflowStore.save_cancelled(db, state, outcome, self.callback_enabled, now)
                    cancelled_at = outcome["cancelled_at"]
                    result = "CANCELLED"
                attempt = {"request_id": request_id, "operation_result": result, "code": code,
                           "previous_status": previous, "cancelled_at": cancelled_at}
                self._audit_cancel(db, owner, now, actor, reason, attempt)
                return attempt
        except (sqlite3.Error, RuntimeError):
            # The entire transaction rolled back. Record only the failed attempt if writable.
            try:
                with closing(sqlite3.connect(self.path)) as db, db:
                    self._audit_cancel(db, owner, self.clock(), actor, reason, error)
            except sqlite3.Error:
                return {**error, "audit_saved": False}
            return error

    def _candidate(self, db, row):
        from .store import ExecutionStore
        from .workflow_store import read_state

        if row is None:
            return None, None, "NOT_FOUND_OR_FORBIDDEN"
        try:
            state = read_state(row)
            if not self.allowed(state.task.shop, state.task.marketplace):
                return None, None, "NOT_FOUND_OR_FORBIDDEN"
            if state.outcome is not None:
                status = state.outcome["status"]
                return state, status, "ALREADY_CANCELLED" if status == "CANCELLED" else "ALREADY_FINISHED"
            previous = ExecutionStore.cancellation_status(db, state.client_id, state.task)
            if previous not in {"WAITING", "PRECHECK", "PRECHECK_RETRY"}:
                return state, previous, "UNVERIFIED" if previous == "UNVERIFIED" else "NOT_CANCELLABLE"
            if (state.stage != "PRECHECK" or state.submission_t0 is not None or state.verification_attempts
                    or state.delivery_attempts or (state.next_attempt_at is None and row["paused_at"] is None)):
                return state, previous, "UNVERIFIED"
            if row["paused_at"] is not None:
                previous = "SYSTEM_PAUSED"
            elif self.read(db)[0]:
                previous = "MANUAL_PAUSED"
            return state, previous, "CANCELLED"
        except (KeyError, AttributeError, TypeError, ValueError, RecursionError):
            return None, None, "UNVERIFIED"

    @staticmethod
    def _audit_cancel(db, owner, now, actor, reason, attempt):
        from .workflow_store import WorkflowStore

        detail = json.dumps({**attempt, "operator_id": actor, "reason": reason}, ensure_ascii=False)
        WorkflowStore.event(db, *owner, now, "CANCEL", attempt["operation_result"], detail, actor)


@dataclass(frozen=True)
class SubmissionGuard:
    epoch: int
    version: int
    token: str

    def allows(self, db: sqlite3.Connection, client_id: str, request_id: str) -> bool:
        if ControlStore.read(db) != (False, self.epoch):
            return False
        return db.execute("""
            SELECT 1 FROM pricing_tasks WHERE client_id=? AND request_id=? AND stage='PRECHECK'
                AND version=? AND claim_token=? AND paused_at IS NULL AND outcome='null'
        """, (client_id, request_id, self.version, self.token)).fetchone() is not None
