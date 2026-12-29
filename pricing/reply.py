"""一次请求当场返回结果：等待后台得出结论，到期仍没有结论就返回失败。

等待期间不占用线程，后台调度与 MCP 共用同一个线程池。
"""
from collections.abc import Awaitable, Callable
from time import monotonic

from anyio import sleep as async_sleep, to_thread

from .contract import ToolResult, parse_amount
from .db.errors import DB_ERRORS, is_transient
from .outcomes import to_reply
from .service import tool_result
from .workflow import PricingWorkflow, WorkflowStopped
from .workflow_store import TaskState

# 等待期间读取任务结论的间隔（秒）。
_POLL_INTERVAL = 1.0
# 到期处理遇到短暂数据库故障（如与后台提交同时锁定任务而死锁）时最多再试的次数，须在平台 60 秒超时前结束。
_SETTLE_RETRIES = 2


async def wait_reply(
    workflow: PricingWorkflow, request_id: str, started: float, *,
    clock: Callable[[], float] = monotonic, sleep: Callable[[float], Awaitable[None]] = async_sleep,
) -> ToolResult:
    """等到任务有结论为止，最多等到 started 之后 reply_timeout 秒。

    到期仍没有结论的返回失败：没提交的取消，已提交的由后台继续回查。没能给出答复就退出时交给后台善后。
    """
    deadline = started + workflow.reply_timeout
    with workflow.waiting(request_id):
        while (left := deadline - clock()) > 0:
            await sleep(min(_POLL_INTERVAL, left))
            try:
                state = await to_thread.run_sync(workflow.get, request_id)
            except DB_ERRORS as exc:
                if not is_transient(exc):
                    raise
                state = None  # 数据库短暂不可用，下一次再读
            if state is not None and state.outcome is not None:
                return to_reply(state.outcome)
            if workflow.stopped:
                raise WorkflowStopped("后台已停止，等待中的请求没有结果")
        for left in range(_SETTLE_RETRIES, -1, -1):
            try:
                return await to_thread.run_sync(workflow.settle_reply, request_id)
            except DB_ERRORS as exc:
                if not left or not is_transient(exc):
                    raise
            await sleep(_POLL_INTERVAL)


def reply_again(workflow: PricingWorkflow, state: TaskState) -> ToolResult:
    """再次收到同一个请求编号：不等待，也不改价。正在处理返回失败，已结束且现价等于目标价返回成功。"""
    if state.outcome is None:
        state = workflow.answer_resend(state)
    task, outcome = state.task, state.outcome
    if outcome is None:
        return tool_result("LISTING_BUSY", "该编号的改价仍在处理中，请稍后再试", retryable=True,
                           data={"request_id": task.request_id})
    reply = to_reply(outcome)
    if reply["ok"]:
        return reply
    quote = workflow.service.get_price(
        workflow.access, shop=task.shop, seller_sku=task.seller_sku, marketplace=task.marketplace)
    data = quote["data"]
    if (quote["ok"] and parse_amount(data["current_price"]) == parse_amount(task.new_price)
            and outcome.get("currency") in (None, data["currency"])):
        done = {"code": "PRICE_ALREADY_AT_TARGET", "message": "当前价已等于目标价"}
        return {"ok": True, **done, "retryable": False, "data": {
            **reply["data"], **done, "status": "SUCCESS", "actual_price": data["current_price"],
            "actual_currency": data["currency"], "checked_at": data["observed_at"]}}
    message = "该编号的改价已结束且未成功，请用新的请求编号和审批编号重新发起"
    return {**reply, "message": message, "data": {**reply["data"], "message": message}}
