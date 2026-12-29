import json
import logging
from pathlib import Path
from time import monotonic, perf_counter
from traceback import walk_tb

from anyio import sleep as async_sleep, to_thread
from jsonschema import Draft202012Validator
from mcp import types

from pricing.contract import ToolResult
from pricing.db.errors import fault_name
from pricing.log_fields import write
from pricing.reply import reply_again, wait_reply
from pricing.service import ClientAccess, PricingService, tool_result
from pricing.workflow import NOT_READY, PricingWorkflow
from pricing.workflow_store import TaskState


_CALL = logging.getLogger("mcp.call")
_ROOT = Path(__file__).resolve().parents[1]
_QUERY = "get_amazon_listing_price"
_UPDATE = "update_amazon_listing_price"
_TARGET_FIELDS = {
    "shop": {"type": "string", "minLength": 1},
    "seller_sku": {"type": "string", "minLength": 1},
    "marketplace": {"type": "string", "pattern": "^[A-Z]{2}$"},
}
_REQUEST_ID = {"type": "string", "minLength": 1, "maxLength": 128}
_PRICE = {"type": "string", "pattern": r"^[0-9]+(\.[0-9]+)?$"}
_SCHEMAS = {
    _QUERY: {
        "type": "object",
        "additionalProperties": False,
        "properties": {**_TARGET_FIELDS, "request_id": _REQUEST_ID},
        "required": list(_TARGET_FIELDS),
    },
    _UPDATE: {
        "type": "object",
        "additionalProperties": False,
        "properties": {
            **_TARGET_FIELDS,
            "request_id": _REQUEST_ID,
            "approval_id": {"type": "string", "minLength": 1},
            "operator_id": {"type": "string", "minLength": 1},
            "new_price": _PRICE,
            "expected_current_price": _PRICE,
            "reason": {"type": "string", "maxLength": 500},
            "dry_run": {"type": "boolean", "default": True},
        },
        "required": [*_TARGET_FIELDS, "request_id", "approval_id", "operator_id", "new_price"],
    },
}
_VALIDATORS = {name: Draft202012Validator(schema) for name, schema in _SCHEMAS.items()}


def tool_definitions() -> list[types.Tool]:
    return [
        types.Tool(
            name=_QUERY, description="读取当前 B2C 基础价，或用原请求编号查询改价的最终结论",
            inputSchema=_SCHEMAS[_QUERY],
        ),
        types.Tool(
            name=_UPDATE, description="运营确认后提交单条改价，默认只试运行。正式改价最多等待约 50 秒，返回改价成功或失败",
            inputSchema=_SCHEMAS[_UPDATE],
        ),
    ]


def _where(exc: BaseException) -> str:
    """异常在本项目代码中的最后位置；只给文件名和行号，不带异常内容。"""
    frames = [(Path(frame.f_code.co_filename), line) for frame, line in walk_tb(exc.__traceback__)]
    own = [item for item in frames if _ROOT in item[0].parents and "site-packages" not in item[0].parts]
    path, line = (own or frames)[-1]
    return f"{path.name}:{line}"


def _log_call(access: ClientAccess, name: str, args: dict[str, object], started: float, *,
              result: ToolResult | None = None, error: Exception | None = None) -> None:
    """每次工具调用只记一行，不记录请求全文和刊登接口响应。"""
    data = result["data"] if result else {}
    ok = result is not None and result["ok"]
    write(
        _CALL, logging.ERROR if error else logging.INFO if ok else logging.WARNING,
        tool=name, request_id=args.get("request_id"), client=access.client_id,
        shop=args.get("shop"), sku=args.get("seller_sku"), site=args.get("marketplace"),
        approval_id=args.get("approval_id"), operator_id=args.get("operator_id"),
        dry_run=args.get("dry_run", True) if name == _UPDATE else None,
        old=data.get("old_price"), new=args.get("new_price"),
        price=data.get("current_price") if name == _QUERY else None,
        code=result["code"] if result else None, status=data.get("execution_status") or data.get("status"),
        submission_id=data.get("amazon_submission_id"), reason=result["message"] if result and not ok else None,
        error=fault_name(error) if error else None, at=_where(error) if error else None,
        cost_ms=round((perf_counter() - started) * 1000),
    )


async def answer_tool(
    service: PricingService, access: ClientAccess, name: str, arguments: dict[str, object],
    workflow: PricingWorkflow | None = None, *, clock=monotonic, sleep=async_sleep,
) -> types.CallToolResult:
    """处理一次工具调用。正式改价写入后台任务后等待结论，等待期间不占用线程。"""
    started, received = perf_counter(), clock()
    try:
        result = await to_thread.run_sync(_run_tool, service, access, name, arguments, workflow)
        if isinstance(result, TaskState):
            result = await wait_reply(workflow, result.task.request_id, received, clock=clock, sleep=sleep)
    except Exception as exc:
        _log_call(access, name, arguments, started, error=exc)
        raise
    _log_call(access, name, arguments, started, result=result)
    if "upstream_error" in result["data"]:
        # 刊登接口的错误细节只写日志和任务事件。
        result = {**result, "data": {k: v for k, v in result["data"].items() if k != "upstream_error"}}
    return types.CallToolResult(
        isError=not result["ok"],
        structuredContent=result,
        content=[types.TextContent(type="text", text=json.dumps(result, ensure_ascii=False))],
    )


def _run_tool(
    service: PricingService, access: ClientAccess, name: str, arguments: dict[str, object],
    workflow: PricingWorkflow | None,
) -> ToolResult | TaskState:
    """执行一次工具调用；第一次收到的正式改价返回任务，由调用方等待结论。"""
    validator = _VALIDATORS.get(name)
    if validator is None:
        return tool_result("INVALID_ARGUMENT", "未知工具名称")
    if name == _UPDATE and ("approval_id" not in arguments or "operator_id" not in arguments):
        return tool_result("APPROVAL_REQUIRED", "缺少运营确认记录或操作人")
    if not validator.is_valid(arguments):
        return tool_result("INVALID_ARGUMENT", "请求字段或数据类型不符合工具契约")
    if name == _QUERY:
        if workflow is not None and "request_id" in arguments:
            saved = workflow.conclusion(**arguments)
            if saved is not None:
                return saved
        return service.get_price(access, **arguments)
    arguments = {"dry_run": True} | arguments
    if arguments["dry_run"]:
        return service.update_price(access, **arguments)
    if workflow is None:
        checked = service.check_update(access, **arguments)
        return checked if isinstance(checked, dict) else NOT_READY
    accepted = workflow.accept(arguments)
    if isinstance(accepted, TaskState) and not accepted.newly_enqueued:
        return reply_again(workflow, accepted)
    return accepted
