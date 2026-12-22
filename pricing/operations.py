"""Local operations on persisted asynchronous tasks. Never submit a price change."""

import json
from collections.abc import Callable
from datetime import UTC, datetime
from math import isfinite
from time import time

from .control_store import ControlStore
from .db.tx import Tx, tx
from .service import ClientAccess, PricingService
from .workflow_store import TaskState, WorkflowStore, read_state


def _with_created(row):
    """创建时间：优先入队事件时间；缺失时取执行记录最早事件（ISO 字符串，取整秒，与原 unixepoch 语义一致）。"""
    created = row["start_at"]
    if created is None and row["first_execution_event"] is not None:
        created = int(datetime.fromisoformat(row["first_execution_event"]).timestamp())
    return _Created(row, created)


class _Created(dict):
    """在行上叠加 created 列，其余列名保持不变。"""

    def __init__(self, row, created):
        super().__init__(zip(row.keys(), row))
        self["created"] = created


def _reference(value: str) -> str:
    if not value.strip() or len(value) > 128 or not value.isprintable():
        raise ValueError("A printable operator or evidence reference is required")
    return value.strip()


class TaskAdmin:
    def __init__(
        self, service: PricingService, access: ClientAccess, *, can_resend: bool = False, clock: Callable[[], float] = time,
        notice_source: str | None = None,
    ):
        if not access.can_read:
            raise PermissionError("Read permission required")
        self.service = service
        self.store = WorkflowStore(service.store.pool)
        self.access = access
        self.client = access.client_id
        self.can_resend = can_resend
        self.clock = clock
        self.notice_source = notice_source or access.client_id

    def _allowed(self, shop: str, market: str) -> bool:
        if not isinstance(shop, str) or not isinstance(market, str):
            return False
        return shop in self.access.allowed_shops and ("GB" if market == "UK" else market) in self.access.allowed_marketplaces

    def _task(self, db: Tx, request_id: str, *, lock: bool = False) -> TaskState:
        row = self.store.find(db, self.client, request_id, lock=lock)
        if row is None:
            raise ValueError("Task not found")
        state = read_state(row)
        if not self._allowed(state.task.shop, state.task.marketplace):
            raise PermissionError("Task outside allowed shops or marketplaces")
        return state

    def health(self) -> dict:
        with tx(self.store.pool) as db:
            paused, epoch = ControlStore.read(db)
            system = db.execute("SELECT 1 FROM pricing_tasks WHERE client_id=%s AND paused_at IS NOT NULL LIMIT 1",
                                (self.client,)).fetchone()
            controls = {"manual_paused": paused, "pause_epoch": epoch, "system_paused": system is not None,
                        **self._notice_health(db)}
            row = db.execute("SELECT * FROM workflow_health WHERE client_id=%s", (self.client,)).fetchone()
        if row is None:
            return {**controls, "healthy": False, "status": "NO_HEARTBEAT"}
        fresh = 0 <= self.clock() - row["heartbeat_at"] <= 60
        healthy = fresh and row["status"] == "RUNNING" and row["consecutive_errors"] < 3
        return {**dict(row), **controls, "healthy": healthy}

    def _notice_health(self, db) -> dict:
        """Sanitized counts and per-domain protection, read from the database mirror only."""
        domains = {}
        for (body,) in db.execute("SELECT body FROM fault_facts WHERE source=%s ORDER BY seq", (self.notice_source,)):
            fact = json.loads(body)
            domains[fact["domain"]] = "CLOSED" if fact["state"]["opened_at"] is None else "OPEN"
        backlog = dict(db.execute("""SELECT status, count(*) FROM exception_notices
                                     WHERE source_id=%s AND status<>'SENT' GROUP BY status""", (self.notice_source,)))
        return {"fault_domains": domains, "notice_backlog": backlog}

    def tasks(self, kind: str, *, older_than: float = 0) -> list[dict]:
        if kind not in {"unknown", "unfinished", "failed", "isolated", "resolved", "cancelled"}:
            raise ValueError("Invalid task filter")
        if not isfinite(older_than) or older_than < 0:
            raise ValueError("Age must be a non-negative number of seconds")
        now = self.clock()
        results = []
        with tx(self.store.pool) as db:
            rows = db.execute("""
                SELECT t.*, e.status AS execution, e.occupied AS occupied, e.shop, e.marketplace, e.seller_sku,
                    wstart.event_at AS start_at, (SELECT min(event_at) FROM execution_events x
                        WHERE x.client_id=t.client_id AND x.request_id=t.request_id) AS first_execution_event,
                    wfinal.event_at AS finished,
                    wlast.event_at AS delivered_at, wlast.detail AS delivery_error,
                    wfault.status AS fault_status, wfault.detail AS error_type, wfault.event_at AS fault_at,
                    (SELECT count(*) FROM workflow_events w WHERE w.client_id=t.client_id
                        AND w.request_id=t.request_id AND w.kind='RESEND') AS resends
                FROM pricing_tasks t
                LEFT JOIN executions e USING(client_id, request_id)
                LEFT JOIN workflow_events wstart ON wstart.client_id=t.client_id AND wstart.request_id=t.request_id
                    AND wstart.kind='ENQUEUE'
                LEFT JOIN workflow_events wfinal ON wfinal.client_id=t.client_id AND wfinal.request_id=t.request_id
                    AND wfinal.kind='OUTCOME'
                LEFT JOIN workflow_events wlast ON wlast.id=(SELECT max(id) FROM workflow_events w
                    WHERE w.client_id=t.client_id AND w.request_id=t.request_id AND w.kind IN ('DELIVERY','RESEND'))
                LEFT JOIN workflow_events wfault ON wfault.id=(SELECT max(id) FROM workflow_events w
                    WHERE w.client_id=t.client_id AND w.request_id=t.request_id AND w.kind='FAULT')
                WHERE t.client_id=%s AND (%s != 'failed' OR t.delivery_status='FAILED')
                    AND (%s != 'isolated' OR wfault.status='ISOLATED')
            """, (self.client, kind, kind)).fetchall()
            rows = sorted((_with_created(row) for row in rows),
                          key=lambda row: (row["created"] is not None, row["created"] or 0, row["request_id"]))
            for row in rows:
                isolated = row["fault_status"] == "ISOLATED"
                try:
                    state = read_state(row)
                    task = state.task
                    shop, market, sku = task.shop, task.marketplace, task.seller_sku
                    reported = (state.outcome or {}).get("status")
                except (ValueError, KeyError, TypeError, AttributeError, RecursionError):
                    if not isolated or kind != "isolated":
                        continue
                    shop, market, sku = row["shop"], row["marketplace"], row["seller_sku"]
                    reported = None
                if not self._allowed(shop, market) and not (kind == "isolated" and shop is None):
                    continue
                # A manual release (occupied cleared on an unverified status) also settles the review.
                released = row["execution"] in {"SUBMITTED", "UNKNOWN"} and row["occupied"] == 0
                resolved = reported == "UNKNOWN" and (row["execution"] in {"CONFIRMED", "REJECTED"} or released)
                pending = reported == "UNKNOWN" and not resolved
                if not {
                    "unknown": pending or (not reported and row["execution"] == "UNKNOWN"),
                    "unfinished": not reported or pending or row["delivery_status"] in {"PENDING", "RESEND_PENDING"},
                    "failed": row["delivery_status"] == "FAILED",
                    "isolated": isolated,
                    "resolved": resolved,
                    "cancelled": reported == "CANCELLED",
                }[kind]:
                    continue
                since = row["created"]
                if kind == "isolated":
                    since = row["fault_at"]
                elif kind == "failed" and row["delivered_at"] is not None:
                    since = row["delivered_at"]
                elif kind == "unknown" and row["finished"] is not None:
                    since = row["finished"]
                if older_than and (since is None or now - since < older_than):
                    continue
                results.append({
                    "request_id": row["request_id"], "shop": shop, "marketplace": market, "seller_sku": sku,
                    "since": since, "execution_status": row["execution"], "original_status": reported,
                    "delivery_status": row["delivery_status"], "delivery_attempts": row["delivery_attempts"],
                    "last_delivery_at": row["delivered_at"], "http_status": row["delivery_http_status"],
                    "last_error": row["delivery_error"], "resends": row["resends"], "fault": row["error_type"],
                })
        return results

    def cancel(self, request_ids: list[str], actor: str, reason: str) -> list[dict]:
        actor = _reference(actor)
        if not reason.strip() or not reason.isprintable():
            raise ValueError("A printable cancellation reason is required")
        controls = ControlStore(
            self.service.store.pool, clock=self.clock, callback_enabled=self.can_resend,
            allowed=lambda shop, market: self.access.can_write and self._allowed(shop, market),
        )
        return [controls.cancel_one(self.client, rid, actor, reason.strip()) for rid in request_ids]

    def history(self, request_id: str) -> list[dict]:
        with tx(self.store.pool) as db:
            self._task(db, request_id)
            return [dict(row) for row in db.execute("""
                SELECT event_at, kind, status, detail, actor FROM workflow_events
                WHERE client_id=%s AND request_id=%s ORDER BY id
            """, (self.client, request_id))]

    def resend(self, request_id: str, actor: str) -> None:
        if not self.can_resend or not self.access.can_write:
            raise PermissionError("Enabled callback and write permission required")
        actor = _reference(actor)
        with tx(self.store.pool) as db:
            state = self._task(db, request_id, lock=True)
            if state.delivery_status != "FAILED" or not state.outcome:
                raise ValueError("Only failed deliveries with saved results may be resent")
            now = self.clock()
            db.execute("""
                UPDATE pricing_tasks SET delivery_status='RESEND_PENDING', next_attempt_at=%s,
                    version=version+1, claim_token=NULL
                WHERE client_id=%s AND request_id=%s AND delivery_status='FAILED'
            """, (now, self.client, request_id))
            self.store.event(db, self.client, request_id, now, "REQUEST_RESEND", "PENDING", actor=actor)

    def recheck(self, request_id: str, actor: str) -> dict:
        actor = _reference(actor)
        with tx(self.store.pool) as db:
            state = self._task(db, request_id)
            record = self.service.store.get(self.client, request_id)
            if not record or record.status not in {"SUBMITTED", "UNKNOWN"}:
                raise ValueError("Only an unresolved execution can be checked")
            if record.fingerprint != state.task.normalized()[2]:
                raise ValueError("Execution does not match the stored task")
            self.store.event(db, self.client, request_id, self.clock(), "REQUEST_RECHECK", record.status, actor=actor)
        # A GET through the normal verification path is the only way to change the execution here.
        task = state.task
        result = self.service.get_price(
            self.access, shop=task.shop, marketplace=task.marketplace, seller_sku=task.seller_sku, request_id=request_id,
        )
        data = result["data"]
        status = data.get("execution_status", record.status)
        with tx(self.store.pool) as db:
            self.store.event(db, self.client, request_id, self.clock(), "RECHECK", status, result["code"], actor)
        return {
            "status": status, "code": result["code"], "current_price": data.get("current_price") if result["ok"] else None,
            "currency": data.get("observed_currency", data.get("currency")) if result["ok"] else None,
            "target_price": task.new_price, "target_currency": record.result["data"]["currency"],
        }

    def review(self, request_id: str, actor: str, decision: str, evidence: str) -> None:
        """Record a human review, never force-unlock an unresolved listing."""
        actor, evidence = _reference(actor), _reference(evidence)
        with tx(self.store.pool) as db:
            state = self._task(db, request_id, lock=True)
            if (state.outcome or {}).get("status") != "UNKNOWN":
                raise ValueError("Review requires an UNKNOWN outcome")
            record = db.execute("SELECT status, fingerprint FROM executions WHERE client_id=%s AND request_id=%s FOR UPDATE",
                                (self.client, request_id)).fetchone()
            if not record or record["fingerprint"] != state.task.normalized()[2]:
                raise ValueError("Missing or unrelated execution")
            supported = record["status"] if record["status"] in {"CONFIRMED", "REJECTED"} else "UNKNOWN"
            if decision != supported:
                raise ValueError("Review conflicts with verified evidence")
            self.store.event(db, self.client, request_id, self.clock(), "REVIEW", decision, evidence, actor)

    def release(self, request_id: str, actor: str, evidence: str) -> None:
        """Release the listing of an unresolved submission after a documented manual check.

        The execution keeps its unverified status and the approval stays consumed, so the
        original approval can never authorize another submission.
        """
        actor, evidence = _reference(actor), _reference(evidence)
        if not self.access.can_write:
            raise PermissionError("Write permission required")
        with tx(self.store.pool) as db:
            state = self._task(db, request_id, lock=True)
            if (state.outcome or {}).get("status") != "UNKNOWN":
                raise ValueError("Release requires an UNKNOWN outcome")
            owner = self.client, request_id
            changed = db.execute("""
                UPDATE executions SET occupied=0, updated_at=%s
                WHERE client_id=%s AND request_id=%s AND fingerprint=%s AND occupied=1 AND retry_precheck=0
                  AND status IN ('SUBMITTED','UNKNOWN')
            """, (datetime.now(UTC).isoformat(), *owner, state.task.normalized()[2])).rowcount
            if changed != 1:
                raise ValueError("No unresolved listing to release")
            ledger = db.execute("""
                UPDATE approval_executions SET pending=0, consumption='CONSUMED', updated_at=%s
                WHERE client_id=%s AND request_id=%s AND pending=1 AND stage IN ('SENT','UNKNOWN')
            """, (datetime.now(UTC).isoformat(), *owner)).rowcount
            if ledger != 1:
                raise RuntimeError("Approval history does not match the unresolved submission")
            self.store.event(db, self.client, request_id, self.clock(), "RELEASE", "RELEASED", evidence, actor)
