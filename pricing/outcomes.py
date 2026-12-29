"""最终结论的回传报文：取消结论的内容，以及内部状态到平台状态的转换。"""

from datetime import UTC, datetime
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .contract import ToolResult
    from .workflow_store import TaskState


# 等待到期或服务重启时，由系统自动取消的操作人。
SYSTEM = "SYSTEM"
# 对外算作成功的内部状态。
SUCCEEDED = frozenset({"CONFIRMED", "NO_CHANGE"})
# 查价连续失败的原因码：没有提交过，之后可以用原编号重新执行。
READ_FAILURES = frozenset({"UPSTREAM_READ_FAILED", "UPSTREAM_RATE_LIMITED", "UPSTREAM_AUTH_FAILED"})


def to_callback(outcome: dict[str, object]) -> dict[str, object]:
    """对外报文：status 只有 SUCCESS 和 FAILED，原因看 code 和 message，其他字段原样保留。"""
    done = outcome["status"] in SUCCEEDED
    data = {**outcome, "status": "SUCCESS" if done else "FAILED"}
    data.pop("rerun", None)  # 内部标记：确定没有提交过，允许 MCP 用原编号重新执行
    return data


def to_reply(outcome: dict[str, object]) -> "ToolResult":
    """把已保存的结论转为当场返回的内容；data 与回传报文一致。retryable 表示可以用原编号重新执行。"""
    data = to_callback(outcome)
    return {"ok": data["status"] == "SUCCESS", "code": data["code"], "message": data["message"],
            "retryable": bool(outcome.get("rerun")), "data": data}


def build_cancelled(state: "TaskState", actor: str, reason: str, at: float, message: str = "提交前已取消") -> dict:
    task = state.task
    observation = state.observation or {}
    return {
        "request_id": task.request_id, "shop": task.shop, "seller_sku": task.seller_sku,
        "marketplace": task.marketplace, "target_price": task.new_price,
        "old_price": None, "currency": None, "amazon_submission_id": None,
        "actual_price": observation.get("actual_price"), "actual_currency": observation.get("actual_currency"),
        "checked_at": observation.get("checked_at"),
        "status": "CANCELLED", "code": "CANCELLED_BEFORE_SUBMISSION", "message": message,
        "cancel_reason": reason, "cancelled_by": actor, "cancelled_at": datetime.fromtimestamp(at, UTC).isoformat(),
        **({"rerun": True} if actor == SYSTEM else {}),
    }
