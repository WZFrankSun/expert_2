import re
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, InvalidOperation

from integrations.sp_http import SpHttpClient

from .contract import Target, normalize_issues


@dataclass(frozen=True)
class ListingSnapshot:
    target: Target
    price: Decimal | None
    currency: str | None
    product_type: str | None
    listing_status: tuple[str, ...]
    issues: tuple[dict[str, object], ...]
    observed_at: datetime


def _object_list(value: object) -> list[dict]:
    return [item for item in value if isinstance(item, dict)] if isinstance(value, list) else []


def _first_object(value: object) -> dict:
    if isinstance(value, list) and value and isinstance(value[0], dict):
        return value[0]
    return {}


def _strings(value: object) -> tuple[str, ...]:
    return tuple(item for item in value if isinstance(item, str)) if isinstance(value, list) else ()


def parse_listing(target: Target, body: dict[str, object], observed_at: datetime) -> ListingSnapshot:
    attributes = body.get("attributes")
    offers = _object_list(attributes.get("purchasable_offer")) if isinstance(attributes, dict) else []
    offer = next(
        (
            candidate for candidate in offers
            if str(candidate.get("audience") or "ALL").strip().upper() in {"ALL", "B2C"}
            and candidate.get("marketplace_id") in (None, "", target.marketplace_id)
        ),
        {},
    )
    schedule = _first_object(_first_object(offer.get("our_price")).get("schedule"))
    raw_price = schedule.get("value_with_tax")
    price = None
    if isinstance(raw_price, (str, int, float, Decimal)) and not isinstance(raw_price, bool):
        try:
            amount = Decimal(str(raw_price))
            if amount.is_finite() and amount > 0 and -1000 <= amount.adjusted() <= 1000:
                price = amount
        except InvalidOperation:
            pass
    raw_currency = offer.get("currency")
    currency = raw_currency if isinstance(raw_currency, str) and re.fullmatch(r"[A-Z]{3}", raw_currency) else None
    summaries = _object_list(body.get("summaries"))
    summary = next((entry for entry in summaries if entry.get("marketplaceId") == target.marketplace_id), {})
    if not summary and len(summaries) == 1 and not summaries[0].get("marketplaceId"):
        summary = summaries[0]
    product_type = summary.get("productType")
    return ListingSnapshot(
        target,
        price,
        currency,
        product_type if isinstance(product_type, str) and product_type else None,
        _strings(summary.get("status")),
        normalize_issues(body.get("issues")),
        observed_at,
    )


def read_listing(http: SpHttpClient, target: Target, *, timeout: float | None = None) -> ListingSnapshot:
    item = http.get_item(target) if timeout is None else http.get_item(target, timeout=timeout)
    return parse_listing(target, item, datetime.now(UTC))


def listing_data(snapshot: ListingSnapshot) -> dict[str, object]:
    return {
        "shop": snapshot.target.shop,
        "seller_sku": snapshot.target.seller_sku,
        "marketplace": snapshot.target.marketplace,
        "current_price": format(snapshot.price, "f") if snapshot.price is not None else None,
        "currency": snapshot.currency,
        "product_type": snapshot.product_type,
        "listing_status": list(snapshot.listing_status),
        "issues": list(snapshot.issues),
        "observed_at": snapshot.observed_at.isoformat(),
    }
