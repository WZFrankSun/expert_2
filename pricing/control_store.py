import json
from dataclasses import dataclass
from time import time

import pymysql

from .db.tx import Tx, tx
from .outcomes import SYSTEM, build_cancelled


class ControlStore:
    def __init__(self, pool, *, clock=time, callback_enabled=False, allowed=None):
        self.clock = clock
        self.callback_enabled = callback_enabled
        self.allowed = allowed if allowed is not None else lambda shop, market: True
        self.pool = pool

    @staticmethod
    def read(db: Tx, *, lock: str = "") -> tuple[bool, int]:
        """workflow_controls 固定单行 id=1，由建表脚本写入。

        lock="FOR UPDATE" 用于修改；lock="FOR SHARE" 用于提交前校验，使暂停命令等待在途的提交事务结束。
        """
        row = db.execute("SELECT paused, epoch FROM workflow_controls WHERE id=1 " + lock).fetchone()
        return (bool(row[0]), row[1]) if row else (False, 0)

    def current(self) -> tuple[bool, int]:
        with tx(self.pool) as db:
            return self.read(db)

    def set_paused(self, paused: bool, actor: str) -> int:
        if type(paused) is not bool or not actor.strip() or len(actor) > 128 or not actor.isprintable():
            raise ValueError("A boolean pause state and printable operator are required")
        with tx(self.pool) as db:
            previous, epoch = self.read(db, lock="FOR UPDATE")
            at = time()
            epoch += int(previous != paused)
            db.execute("UPDATE workflow_controls SET paused=%s, epoch=%s, actor=%s, event_at=%s WHERE id=1",
                       (int(paused), epoch, actor.strip(), at))
            db.execute("INSERT INTO workflow_control_events (paused, epoch, actor, event_at) VALUES (%s,%s,%s,%s)",
                       (int(paused), epoch, actor.strip(), at))
            return epoch

    def cancel_one(self, client_id: str, request_id: str, actor: str, reason: str,
                   message: str = "提交前已取消") -> dict:
        """取消一条确定没有提交过的任务。

        actor 为 SYSTEM 时，暂时隔离的任务也取消，防止恢复后在没人等待时改价；出错时抛出原始异常，由调用方决定是否重试。
        """
        from .workflow_store import WorkflowStore

        owner = client_id, request_id
        error = {"request_id": request_id, "operation_result": "STORAGE_ERROR", "code": "STORAGE_ERROR",
                 "previous_status": None, "cancelled_at": None}
        try:
            with tx(self.pool) as db:
                now = self.clock()
                row = WorkflowStore.find(db, *owner, lock=True)
                state, previous, code = self._candidate(db, row, actor == SYSTEM)
                result = "REFUSED"
                cancelled_at = None
                if code == "ALREADY_CANCELLED":
                    result = code
                    cancelled_at = state.outcome.get("cancelled_at")
                elif code == "CANCELLED":
                    from .store import ExecutionStore

                    outcome = build_cancelled(state, actor, reason, now, message)
                    ExecutionStore.cancel_precheck(db, client_id, state.task, outcome)
                    WorkflowStore.save_cancelled(db, state, outcome, self.callback_enabled, now)
                    cancelled_at = outcome["cancelled_at"]
                    result = "CANCELLED"
                attempt = {"request_id": request_id, "operation_result": result, "code": code,
                           "previous_status": previous, "cancelled_at": cancelled_at}
                self._audit_cancel(db, owner, now, actor, reason, attempt)
                return attempt
        except (pymysql.MySQLError, RuntimeError, OSError):
            if actor == SYSTEM:
                raise
            # 整个事务已回滚（提交结果不确定时同样按失败处理，不自动重试）；可写时只记录失败的尝试。
            try:
                with tx(self.pool) as db:
                    self._audit_cancel(db, owner, self.clock(), actor, reason, error)
            except (pymysql.MySQLError, RuntimeError, OSError):
                return {**error, "audit_saved": False}
            return error

    def _candidate(self, db, row, system=False):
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
                    or state.delivery_attempts
                    or (state.next_attempt_at is None and row["paused_at"] is None and not system)):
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

    def allows(self, db: Tx, client_id: str, request_id: str) -> bool:
        if ControlStore.read(db, lock="FOR SHARE") != (False, self.epoch):
            return False
        return db.execute("""
            SELECT 1 FROM pricing_tasks WHERE client_id=%s AND request_id=%s AND stage='PRECHECK'
                AND version=%s AND claim_token=%s AND paused_at IS NULL AND outcome='null'
        """, (client_id, request_id, self.version, self.token)).fetchone() is not None
