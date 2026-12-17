import json

from jsonschema import Draft202012Validator
from mcp import types

from pricing.service import ClientAccess, PricingService, tool_result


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
            name=_QUERY, description="读取当前 B2C 基础价，或用原请求编号回查改价",
            inputSchema=_SCHEMAS[_QUERY],
        ),
        types.Tool(
            name=_UPDATE, description="运营确认后提交单条改价，默认只试运行",
            inputSchema=_SCHEMAS[_UPDATE],
        ),
    ]


def call_pricing_tool(
    service: PricingService, access: ClientAccess, name: str, arguments: dict[str, object],
) -> types.CallToolResult:
    validator = _VALIDATORS.get(name)
    if validator is None:
        result = tool_result("INVALID_ARGUMENT", "未知工具名称")
    elif name == _UPDATE and ("approval_id" not in arguments or "operator_id" not in arguments):
        result = tool_result("APPROVAL_REQUIRED", "缺少运营确认记录或操作人")
    elif not validator.is_valid(arguments):
        result = tool_result("INVALID_ARGUMENT", "请求字段或数据类型不符合工具契约")
    elif name == _QUERY:
        result = service.get_price(access, **arguments)
    else:
        result = service.update_price(access, **({"dry_run": True} | arguments))
    return types.CallToolResult(
        isError=not result["ok"],
        structuredContent=result,
        content=[types.TextContent(type="text", text=json.dumps(result, ensure_ascii=False))],
    )
