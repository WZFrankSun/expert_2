"""Approval history. All mutations run in the caller's execution transaction."""

import sqlite3

from .contract import Target


class ApprovalReviewRequired(RuntimeError):
    """Stop workflow scheduling without reporting an unsupported rejection."""


def initialize(db: sqlite3.Connection) -> None:
    db.executescript("""
        CREATE TABLE IF NOT EXISTS approval_executions (
            client_id TEXT NOT NULL, request_id TEXT NOT NULL,
            approval_id TEXT NOT NULL, shop_code TEXT NOT NULL,
            marketplace_id TEXT NOT NULL, seller_sku TEXT NOT NULL,
            fingerprint TEXT NOT NULL, stage TEXT NOT NULL,
            pending INTEGER NOT NULL, consumption TEXT NOT NULL,
            evidence TEXT NOT NULL, updated_at TEXT NOT NULL,
            PRIMARY KEY (client_id, request_id)
        );
        CREATE INDEX IF NOT EXISTS approval_history
            ON approval_executions (shop_code, marketplace_id, seller_sku, approval_id);
        CREATE UNIQUE INDEX IF NOT EXISTS pending_approval_target
            ON approval_executions (shop_code, marketplace_id, seller_sku) WHERE pending = 1;
        CREATE INDEX IF NOT EXISTS execution_history_target
            ON executions (shop_code, marketplace_id, seller_sku);
    """)


def check_approval(
    db: sqlite3.Connection, target: Target, approval_id: str, fingerprint: str, owner: tuple[str, str],
) -> str:
    product = (target.shop_code, target.marketplace_id, target.seller_sku)
    if not isinstance(approval_id, str) or not approval_id.strip():
        return "REVIEW"
    # A retryable precheck can release the execution lock but still owns the product.
    holder = db.execute("""
        SELECT client_id, request_id FROM approval_executions
        WHERE shop_code=? AND marketplace_id=? AND seller_sku=? AND pending=1
    """, product).fetchone()
    if holder and tuple(holder) != owner:
        return "BUSY"

    # Existing execution databases may predate the approval ledger. Do not treat
    # missing history as an unused approval or infer submission from final status.
    inconsistent = db.execute("""
        SELECT 1 FROM executions e LEFT JOIN approval_executions a USING(client_id, request_id)
        WHERE e.shop_code=? AND e.marketplace_id=? AND e.seller_sku=?
          AND (a.request_id IS NULL OR a.fingerprint<>e.fingerprint OR a.stage<>e.status
               OR a.shop_code<>e.shop_code OR a.marketplace_id<>e.marketplace_id
               OR a.seller_sku<>e.seller_sku
               OR a.consumption NOT IN ('AVAILABLE', 'CONSUMED', 'LOCKED')
               OR a.pending<>(e.occupied OR e.retry_precheck)
               OR (a.consumption='LOCKED' AND a.pending=0)
               OR (a.consumption='AVAILABLE' AND a.pending=1)
               OR (a.stage IN ('SUBMITTED','CONFIRMED') AND a.consumption<>'CONSUMED'))
        LIMIT 1
    """, product).fetchone()
    if inconsistent:
        return "REVIEW"

    decision = "ALLOW"
    for prior, state in db.execute("""
        SELECT fingerprint, consumption FROM approval_executions
        WHERE shop_code=? AND marketplace_id=? AND seller_sku=? AND approval_id=?
          AND evidence<>'NEVER_CLAIMED'
    """, (*product, approval_id)):
        if state == "CONSUMED":
            return "CONSUMED"
        if prior != fingerprint:
            decision = "CONFLICT"
    return decision


def register(db, target, approval_id, fingerprint, owner, when, *, claimed=True):
    stage, state, evidence = ("PRECHECK", "LOCKED", "CLAIM") if claimed else ("FAILED", "AVAILABLE", "NEVER_CLAIMED")
    db.execute("""
        INSERT INTO approval_executions
            (client_id, request_id, approval_id, shop_code, marketplace_id, seller_sku,
             fingerprint, stage, pending, consumption, evidence, updated_at)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
    """, (*owner, approval_id, target.shop_code, target.marketplace_id, target.seller_sku,
          fingerprint, stage, int(claimed), state, evidence, when))


def transition(db, client_id, request_id, previous, status, when):
    pending = status in {"PRECHECK", "SUBMITTING", "SUBMITTED", "UNKNOWN"}
    if status in {"SUBMITTED", "CONFIRMED"} or (status == "REJECTED" and previous != "PRECHECK"):
        state = "CONSUMED"
    elif pending:
        state = "LOCKED"
    elif previous == "PRECHECK" and status in {"FAILED", "REJECTED", "NO_CHANGE"}:
        state = "AVAILABLE"
    else:
        state = "REVIEW"
    db.execute("""
        UPDATE approval_executions SET stage=?, pending=?, updated_at=?,
            consumption=CASE WHEN consumption='CONSUMED' THEN consumption ELSE ? END,
            evidence=?
        WHERE client_id=? AND request_id=?
    """, (status, int(pending), when, state, previous + "->" + status, client_id, request_id))
