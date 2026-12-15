import re
from dataclasses import dataclass
from typing import TypedDict

from config import MARKETPLACES, SHOPS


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
    shop_code = SHOPS.get(shop)
    if shop_code is None:
        raise TargetError("UNSUPPORTED_SHOP", "店铺未配置")
    marketplace = "GB" if marketplace == "UK" else marketplace
    marketplace_id = MARKETPLACES.get(marketplace)
    if marketplace_id is None:
        raise TargetError("UNSUPPORTED_MARKETPLACE", "站点未配置")
    return Target(shop, shop_code, seller_sku, marketplace, marketplace_id)


def normalize_issues(value: object, secret: str | None = None) -> tuple[dict[str, object], ...]:
    if not isinstance(value, list):
        return ()

    def safe_text(text: str) -> str:
        if secret:
            text = text.replace(secret, "[redacted]")
        text = re.sub(
            r"(?i)\b(?:bearer\s+|(?:x-api-key|token|password)\s*[:=]\s*)[^\s,;]+",
            "[redacted]",
            text,
        )
        return text[:360]

    issues = []
    for raw in value:
        if not isinstance(raw, dict):
            continue
        issue = {
            field: safe_text(raw[field])
            for field in ("code", "severity", "message", "submissionId")
            if isinstance(raw.get(field), str)
        }
        attributes = raw.get("attributeNames")
        if isinstance(attributes, list):
            issue["attributeNames"] = [safe_text(name) for name in attributes if isinstance(name, str)]
        issues.append(issue)
    return tuple(issues)
