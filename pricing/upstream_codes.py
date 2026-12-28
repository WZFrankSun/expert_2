"""刊登平台业务错误码的含义。HTTP 200 也可能带错误码，不能只看 HTTP 状态。

错误码以刊登平台接口文档为准。预查失败只影响是否重试，提交失败决定是否允许判定“没有改价”。
"""
from integrations.sp_http import UpstreamError


# 刊登平台书面确认“返回该码时一定没有向 Amazon 提交”的错误码。确认前保持为空，提交返回这些码时继续回查。
CONFIRMED_NOT_SENT: frozenset[int] = frozenset()

_SHOP_DISABLED = "只有 'active' 的店铺"
_PRECHECK: dict[object, tuple[str, str, bool]] = {
    10001: ("INVALID_ARGUMENT", "刊登服务判定请求参数不正确", False),
    10002: ("UNSUPPORTED_SHOP", "刊登服务中没有该店铺", False),
    70005: ("PRICE_NOT_AVAILABLE", "目标站点没有可用的 B2C 报价", False),
    20001: ("UPSTREAM_AUTH_FAILED", "刊登服务暂时无法取得店铺凭证", True),
    70001: ("UPSTREAM_READ_FAILED", "暂时无法读取刊登报价", True),
    10500: ("UPSTREAM_READ_FAILED", "暂时无法读取刊登报价", True),
}


def precheck_failure(code: object, message: str | None) -> tuple[str, str, bool] | None:
    """返回对外原因码、说明和是否重试；未列出的错误码返回 None，由调用方按 HTTP 状态处理。"""
    if code == 20001 and _SHOP_DISABLED in (message or ""):
        return "UPSTREAM_FORBIDDEN", "店铺未启用，无法调用刊登服务", False
    return _PRECHECK.get(code)


def submit_verdict(error: UpstreamError) -> str:
    """判断提交失败的性质：REJECTED 为 Amazon 明确拒绝，NOT_SENT 为确定没有提交，其余 UNKNOWN 继续回查。"""
    if error.known_not_submitted or error.server_code in CONFIRMED_NOT_SENT:
        return "NOT_SENT"
    data = error.data
    if error.http_status == 429 or not data:
        return "UNKNOWN"
    if data.get("status") == "INVALID":
        return "REJECTED"
    amazon = data.get("http_status")
    if (error.server_code == 70001 and data.get("status") != "ACCEPTED"
            and type(amazon) is int and 200 <= amazon < 500 and amazon not in (408, 429)):
        return "REJECTED"
    return "UNKNOWN"
