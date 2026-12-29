"""Approval history. All mutations run in the caller's execution transaction."""

from .db.tx import Tx
from .contract import Target


# execution_events 中的分界：之后的事件属于用原编号重新执行的这一次。
REOPENED = "REOPENED"


class ApprovalReviewRequired(RuntimeError):
    """Stop workflow scheduling without reporting an unsupported rejection."""


def check_approval(
    db: Tx, target: Target, approval_id: str, fingerprint: str, owner: tuple[str, str],
) -> str:
    product = (target.shop_code, target.marketplace_id, target.seller_sku)
    if not isinstance(approval_id, str) or not approval_id.strip():
        return "REVIEW"
    # A retryable precheck can release the execution lock but still owns the product.
    holder = db.execute("""
        SELECT client_id, request_id FROM approval_executions
        WHERE shop_code=%s AND marketplace_id=%s AND seller_sku=%s AND pending=1
    """, product).fetchone()
    if holder and tuple(holder) != owner:
        return "BUSY"

    # Existing execution databases may predate the approval ledger. Do not treat
    # missing history as an unused approval or infer submission from final status.
    inconsistent = db.execute("""
        SELECT 1 FROM executions e LEFT JOIN approval_executions a USING(client_id, request_id)
        WHERE e.shop_code=%s AND e.marketplace_id=%s AND e.seller_sku=%s
          AND (a.request_id IS NULL OR a.fingerprint<>e.fingerprint OR NOT (
                   (e.status IN ('PRECHECK','SUBMITTING','UNKNOWN') AND a.stage=e.status)
                   OR (e.status IN ('SUBMITTED','CONFIRMED','REJECTED') AND a.stage='SENT')
                   OR (e.status IN ('FAILED','NO_CHANGE','REJECTED','CANCELLED') AND a.stage='NOT_SENT'))
               OR a.shop_code<>e.shop_code OR a.marketplace_id<>e.marketplace_id
               OR a.seller_sku<>e.seller_sku
               OR a.consumption NOT IN ('AVAILABLE', 'CONSUMED', 'LOCKED')
               OR a.pending<>(e.occupied OR e.retry_precheck)
               OR (a.consumption='LOCKED' AND a.pending=0)
               OR (a.consumption='AVAILABLE' AND a.pending=1)
               OR (a.stage='SENT' AND a.consumption<>'CONSUMED')
               OR (a.stage='NOT_SENT' AND (a.consumption<>'AVAILABLE'
                   OR a.evidence NOT IN ('PRECHECK_FAILED','PRECHECK_REJECTED','PRECHECK_NO_CHANGE',
                                         'PRECHECK_CANCELLED','PRECHECK_EXHAUSTED','NEVER_CLAIMED','UPSTREAM_NOT_DISPATCHED'))))
        LIMIT 1
    """, product).fetchone()
    if inconsistent:
        return "REVIEW"

    decision = "ALLOW"
    for prior, state in db.execute("""
        SELECT fingerprint, consumption FROM approval_executions
        WHERE shop_code=%s AND marketplace_id=%s AND seller_sku=%s AND approval_id=%s
          AND evidence<>'NEVER_CLAIMED'
    """, (*product, approval_id)):
        if state == "CONSUMED":
            return "CONSUMED"
        if prior != fingerprint:
            decision = "CONFLICT"
    return decision


def register(db, target, approval_id, fingerprint, owner, when, *, claimed=True):
    stage, state, evidence = ("PRECHECK", "LOCKED", "CLAIM") if claimed else ("NOT_SENT", "AVAILABLE", "NEVER_CLAIMED")
    db.execute("""
        INSERT INTO approval_executions
            (client_id, request_id, approval_id, shop_code, marketplace_id, seller_sku,
             fingerprint, stage, pending, consumption, evidence, updated_at)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
    """, (*owner, approval_id, target.shop_code, target.marketplace_id, target.seller_sku,
          fingerprint, stage, int(claimed), state, evidence, when))


def classify(previous: str, status: str, known_not_submitted: bool) -> tuple[str, str]:
    if status == "PRECHECK":
        return "PRECHECK", "RETRY"
    if status == "SUBMITTING":
        return "SUBMITTING", "BEFORE_POST"
    if previous == "PRECHECK" and status in {"FAILED", "NO_CHANGE", "REJECTED", "CANCELLED"}:
        return "NOT_SENT", "PRECHECK_" + status
    if previous == "SUBMITTING" and status == "FAILED" and known_not_submitted:
        return "NOT_SENT", "UPSTREAM_NOT_DISPATCHED"
    if status == "UNKNOWN":
        return "UNKNOWN", "UNVERIFIED"
    if status in {"SUBMITTED", "CONFIRMED", "REJECTED"}:
        return "SENT", status
    raise ApprovalReviewRequired("Missing submission evidence")


def record_evidence(
    db: Tx, client_id: str, request_id: str, stage: str, evidence: str,
) -> None:
    """Use only the transaction that won the conditional execution update."""
    if not db.in_transaction:
        raise RuntimeError("Evidence requires the execution transaction")
    row = db.execute("""
        SELECT occupied OR retry_precheck, updated_at FROM executions
        WHERE client_id=%s AND request_id=%s
    """, (client_id, request_id)).fetchone()
    pending, when = row
    state = {"SENT": "CONSUMED", "NOT_SENT": "AVAILABLE"}.get(stage, "LOCKED")
    changed = db.execute("""
        UPDATE approval_executions SET stage=%s, pending=%s, updated_at=%s, consumption=%s, evidence=%s
        WHERE client_id=%s AND request_id=%s AND (consumption<>'CONSUMED' OR %s='CONSUMED')
    """, (stage, pending, when, state, evidence, client_id, request_id, state)).rowcount
    if not changed:
        # Legacy rows without an approval stay under manual review. Preserve
        # their readback and startup recovery, but never start a fresh POST.
        existing = db.execute("SELECT 1 FROM approval_executions WHERE client_id=%s AND request_id=%s",
                              (client_id, request_id)).fetchone()
        if existing or stage == "SUBMITTING":
            raise ApprovalReviewRequired("Cannot validate approval transition")


def _valid_history(history: list[str], status: str) -> bool:
    if not history or history[-1] != status:
        return False
    allowed = {
        "PRECHECK": {"PRECHECK", "NO_CHANGE", "FAILED", "REJECTED", "SUBMITTING", "CANCELLED"},
        "SUBMITTING": {"UNKNOWN", "SUBMITTED", "FAILED", "REJECTED"},
        "UNKNOWN": {"UNKNOWN", "CONFIRMED", "REJECTED"},
        "SUBMITTED": {"SUBMITTED", "CONFIRMED", "REJECTED"},
    }
    return history[0] == "PRECHECK" and all(
        after in allowed.get(before, ()) for before, after in zip(history, history[1:])
    )


def review_inventory(db: Tx) -> list[tuple[int, str, str]]:
    """Read-only preflight. Expose local row numbers and reason codes only."""
    findings = []
    # MySQL 没有 rowid：行号改为按 (client_id, request_id) 排序后的序号，仅用于定位，不含业务数据。
    for number, (client, rid, status, fingerprint) in enumerate(db.execute(
        "SELECT client_id, request_id, status, fingerprint FROM executions ORDER BY client_id, request_id"
    ), start=1):
        owner = (client, rid)
        history = [r[0] for r in db.execute(
            "SELECT status FROM execution_events WHERE client_id=%s AND request_id=%s ORDER BY id", owner
        )]
        if REOPENED in history:  # 只核对最近一次执行
            history = history[len(history) - history[::-1].index(REOPENED):]
        entry = db.execute(
            "SELECT approval_id, fingerprint, stage, evidence FROM approval_executions WHERE client_id=%s AND request_id=%s",
            owner,
        ).fetchone()
        if entry and entry[3] == "NEVER_CLAIMED" and history == [status] and status in {"FAILED", "CANCELLED"}:
            continue
        if not _valid_history(history, status):
            reason = "INCOMPLETE_HISTORY"
        elif not entry or not entry[0]:
            reason = "MISSING_APPROVAL"
        elif not fingerprint or entry[1] != fingerprint:
            reason = "FINGERPRINT_MISMATCH"
        elif status == "FAILED" and "SUBMITTING" in history and entry[3] != "UPSTREAM_NOT_DISPATCHED":
            reason = "MISSING_DISPATCH_EVIDENCE"
        elif entry[2] != classify(history[-2] if len(history) > 1 else "PRECHECK", status,
                                  entry[3] == "UPSTREAM_NOT_DISPATCHED")[0]:
            reason = "UNVERIFIED_STAGE"
        else:
            continue
        findings.append((number, reason, status))
    return findings
