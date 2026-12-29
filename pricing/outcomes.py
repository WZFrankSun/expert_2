"""最终结论的回传报文：取消结论的内容，以及内部状态到平台状态的转换。"""

from datetime import UTC, datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .workflow_store import TaskState


def to_callback(outcome: dict[str, object]) -> dict[str, object]:
    """回传平台的报文：status 只有 SUCCESS 和 FAILED，原因看 code 和 message，其他字段原样保留。"""
    done = outcome["status"] in ("CONFIRMED", "NO_CHANGE")
    return {**outcome, "status": "SUCCESS" if done else "FAILED"}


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
