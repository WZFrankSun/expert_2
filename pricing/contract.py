import hashlib
import json
import re
from dataclasses import astuple, dataclass, replace
from decimal import Decimal
from typing import TypedDict

from config import MARKETPLACES, SHOPS


# 与数据库列宽一致（db/migrations/V001__init.sql）：超长在入口拒绝，不能等写库时才失败。
MAX_APPROVAL_ID, MAX_SELLER_SKU = 128, 255


@dataclass(frozen=True)
class Target:
    shop: str
    shop_code: str
    seller_sku: str
    marketplace: str
    marketplace_id: str


class ToolResult(TypedDict):
    ok: bool
    code: str
    message: str
    retryable: bool
    data: dict[str, object]


class TargetError(ValueError):
    def __init__(self, code: str, message: str):
        super().__init__(message)
        self.code = code


def resolve_target(shop: str, seller_sku: str, marketplace: str) -> Target:
    if not isinstance(seller_sku, str) or not seller_sku.strip() or seller_sku in {".", ".."}:
        raise TargetError("INVALID_ARGUMENT", "请提供有效的 Seller SKU")
    if len(seller_sku) > MAX_SELLER_SKU:
        raise TargetError("INVALID_ARGUMENT", f"Seller SKU 超过 {MAX_SELLER_SKU} 个字符")
    shop_code = SHOPS.get(shop)
    if shop_code is None:
        raise TargetError("UNSUPPORTED_SHOP", "店铺未配置")
    marketplace = "GB" if marketplace == "UK" else marketplace
    marketplace_id = MARKETPLACES.get(marketplace)
    if marketplace_id is None:
        raise TargetError("UNSUPPORTED_MARKETPLACE", "站点未配置")
    return Target(shop, shop_code, seller_sku, marketplace, marketplace_id)


# 键名以 token、secret、password、api key 结尾的赋值，以及 Authorization 头；兼容 JSON 和转义后的 JSON。
_CREDENTIAL = re.compile(
    r"""(?ix)\b(?:
        bearer\s+
        | (?:[a-z0-9_-]{0,40}(?:token|secret|password|api[_-]?key)|authorization)
          [\\"']*\s*[:=]\s*[\\"']*(?:(?:bearer|basic)\s+)?
    )[^\s,;&"'\\}]+""")


def safe_text(text: str, secret: str | None = None) -> str:
    """去掉文本中的凭证并限制长度，供保存和写日志使用。"""
    if secret:
        text = text.replace(secret, "[redacted]")
    return _CREDENTIAL.sub("[redacted]", text)[:360]


def normalize_issues(value: object, secret: str | None = None) -> tuple[dict[str, object], ...]:
    if not isinstance(value, list):
        return ()

    issues = []
    for raw in value:
        if not isinstance(raw, dict):
            continue
        issue = {
            field: safe_text(raw[field], secret)
            for field in ("code", "severity", "message", "submissionId")
            if isinstance(raw.get(field), str)
        }
        attributes = raw.get("attributeNames")
        if isinstance(attributes, list):
            issue["attributeNames"] = [safe_text(name, secret) for name in attributes if isinstance(name, str)]
        issues.append(issue)
    return tuple(issues)


def parse_amount(raw: str) -> Decimal:
    if not isinstance(raw, str) or not re.fullmatch(r"[0-9]+(?:\.[0-9]+)?", raw):
        raise ValueError("金额应为正的十进制字符串")
    amount = Decimal(raw)
    if amount <= 0:
        raise ValueError("金额必须大于零")
    return amount


def format_money(amount: Decimal) -> str:
    text = format(amount, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def request_fingerprint(
    target: Target, approval_id: str, operator_id: str, price: Decimal,
    expected: Decimal | None, reason: str | None,
) -> str:
    # Preserve the existing executions fingerprint format for stored requests.
    return hashlib.sha256(json.dumps((
        astuple(target), approval_id, operator_id, format_money(price),
        format_money(expected) if expected is not None else None, reason,
    ), ensure_ascii=False).encode()).hexdigest()


@dataclass(frozen=True, kw_only=True)
class PricingTask:
    request_id: str
    shop: str
    seller_sku: str
    marketplace: str
    approval_id: str
    operator_id: str
    new_price: str
    expected_current_price: str | None = None
    reason: str | None = None

    def normalized(self) -> tuple["PricingTask", Target, str]:
        target = resolve_target(self.shop, self.seller_sku, self.marketplace)
        if isinstance(self.approval_id, str) and len(self.approval_id) > MAX_APPROVAL_ID:
            raise TargetError("INVALID_ARGUMENT", f"审批编号超过 {MAX_APPROVAL_ID} 个字符")
        price = parse_amount(self.new_price)
        expected = parse_amount(self.expected_current_price) if self.expected_current_price is not None else None
        task = replace(
            self, marketplace=target.marketplace, new_price=format_money(price),
            expected_current_price=format_money(expected) if expected is not None else None,
        )
        return task, target, request_fingerprint(target, self.approval_id, self.operator_id, price, expected, self.reason)
