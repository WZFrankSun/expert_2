"""Persisted cancellation payload for the original result channel."""

from datetime import UTC, datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .workflow_store import TaskState


def build_cancelled(state: "TaskState", actor: str, reason: str, at: float) -> dict:
    task = state.task
    observation = state.observation or {}
    return {
        "request_id": task.request_id, "shop": task.shop, "seller_sku": task.seller_sku,
        "marketplace": task.marketplace, "target_price": task.new_price,
        "old_price": None, "currency": None, "amazon_submission_id": None,
        "actual_price": observation.get("actual_price"), "actual_currency": observation.get("actual_currency"),
        "checked_at": observation.get("checked_at"),
        "status": "CANCELLED", "code": "CANCELLED_BEFORE_SUBMISSION", "message": "提交前已取消",
        "cancel_reason": reason, "cancelled_by": actor, "cancelled_at": datetime.fromtimestamp(at, UTC).isoformat(),
    }
