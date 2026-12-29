"""业务结果日志的 `字段=值` 格式。日志只用于排查，任何日志错误都不影响业务。"""
import logging
import re

# 单个值的长度上限，避免异常输入刷屏。
_MAX_VALUE = 256
_PLAIN = re.compile(r'[^\s"=\\]+')
_OUTCOME = logging.getLogger("pricing.outcome")
_DELIVERY = logging.getLogger("pricing.delivery")
_UPSTREAM = logging.getLogger("pricing.upstream")
_LATE = logging.getLogger("pricing.late")


def _text(value: object) -> str:
    if isinstance(value, bool):
        return str(value).lower()
    if not isinstance(value, (str, int, float)):
        return f"<{type(value).__name__}>"  # 不展开嵌套内容，避免把整个请求写进日志
    text = str(value)[:_MAX_VALUE]
    if _PLAIN.fullmatch(text):
        return text
    # 换行和控制字符由日志格式器统一转义。
    return '"' + text.replace("\\", "\\\\").replace('"', '\\"') + '"'


def kv(**fields: object) -> str:
    """拼成一行 `字段=值`。值为 None 的字段省略，request_id 取不到时固定写 `-`。"""
    if "request_id" in fields:
        fields["request_id"] = fields["request_id"] or "-"
    return " ".join(f"{name}={_text(value)}" for name, value in fields.items() if value is not None)


def write(logger: logging.Logger, level: int, **fields: object) -> None:
    """输出一行业务日志；失败时只告警，不向调用方抛出。"""
    try:
        logger.log(level, "%s", kv(**fields))
    except Exception as exc:  # noqa: BLE001
        logger.error("日志生成失败 error=%s", type(exc).__name__)


def log_outcome(outcome: dict[str, object]) -> None:
    """调价最终结果。只能在结论已提交到数据库之后调用。"""
    done = outcome.get("status") in ("CONFIRMED", "NO_CHANGE")
    internal = outcome.get("code") in ("INTERNAL_ERROR", "SYSTEM_PAUSE_LIMIT")  # 我方或接口故障，需要排查
    issues = ",".join(str(item["code"]) for item in outcome.get("rejection_reasons") or () if item.get("code"))
    write(_OUTCOME, logging.INFO if done else logging.ERROR if internal else logging.WARNING, request_id=outcome.get("request_id"),
          shop=outcome.get("shop"), sku=outcome.get("seller_sku"), site=outcome.get("marketplace"),
          target=outcome.get("target_price"), status=outcome.get("status"), code=outcome.get("code"),
          reason=outcome.get("message"), issues=issues or None)


def log_late_success(outcome: dict[str, object]) -> None:
    """已向调用方返回失败的改价后来生效。平台不会收到更正，需要内部核对。只能在结论已提交到数据库之后调用。"""
    write(_LATE, logging.ERROR, request_id=outcome.get("request_id"), shop=outcome.get("shop"),
          sku=outcome.get("seller_sku"), site=outcome.get("marketplace"), target=outcome.get("target_price"),
          code=outcome.get("code"))


def log_upstream(request_id: str | None, trace: dict[str, object]) -> None:
    """刊登接口的一次错误，含发生阶段和刊登平台返回的原因。只供内部排查，不对外返回。"""
    write(_UPSTREAM, logging.WARNING, request_id=request_id, **trace)


def log_delivery(request_id: str, status: str, attempts: int, error: str | None) -> None:
    """回传最终结果。只能在回传状态已提交到数据库之后调用。"""
    write(_DELIVERY, logging.INFO if status == "DELIVERED" else logging.ERROR,
          request_id=request_id, status=status, attempts=attempts, reason=error)
