"""构造的测试商品与 Kafka 消息，格式遵循《kafka数据对接规范 V3.0》。全部是虚构数据。"""
import json
from dataclasses import dataclass, field

CURRENCY = {"DE": "EUR", "FR": "EUR", "IT": "EUR", "GB": "GBP"}
SHOPS = ("H1-A1", "H4-A1")


@dataclass
class Item:
    """一条调价任务，以及模拟刊登系统对该商品的行为和预期结论。"""
    name: str
    sku: str
    shop: str = "H4-A1"
    marketplace: str = "DE"          # 消息中的站点码，允许 UK
    price: str = "49.99"             # 刊登系统中的现价
    target: str = "42.99"
    expected_current_price: str | None = None
    behavior: str = "normal"         # 见 simulators.Listing
    status: str = "CONFIRMED"
    code: str | None = None
    posts: int = 1
    copies: int = 1                  # 同一消息的投递次数
    request_id: str = field(default="")

    @property
    def market(self) -> str:
        return "GB" if self.marketplace == "UK" else self.marketplace

    def value(self) -> dict:
        body = dict(request_id=self.request_id, approval_id=("APR-" + self.request_id)[:128], operator_id="OP-DRILL",
                    shop=self.shop, seller_sku=self.sku, marketplace=self.marketplace, new_price=self.target,
                    reason="清货调价演练")
        if self.expected_current_price is not None:
            body["expected_current_price"] = self.expected_current_price
        return body

    def message(self) -> tuple[bytes, bytes]:
        return f"{self.shop}|{self.market}|{self.sku}".encode(), json.dumps(self.value(), ensure_ascii=False).encode()


@dataclass
class BadMessage:
    """必须进入死信、不得改价的消息。request_id 可靠时还应产生一条异常通知。"""
    name: str
    key: bytes | None
    raw: bytes
    code: str
    request_id: str | None = None


def normal(count: int, prefix: str = "BULK") -> list[Item]:
    markets = ("DE", "FR", "IT", "GB")
    return [Item(f"normal-{i}", f"{prefix}-SKU-{i:04}", shop=SHOPS[i % 2], marketplace=markets[i % 4],
                 price=f"{50 + i % 40}.99", target=f"{30 + i % 15}.49", request_id=f"{prefix}-{i:04}")
            for i in range(count)]


def special() -> list[Item]:
    """覆盖协议中的各种结论和边界。"""
    items = [
        Item("uk-alias", "UK-SKU-1", marketplace="UK", expected_current_price="49.99"),
        Item("sku-with-symbols", "SKU A/B+1%?#ü", marketplace="FR"),
        Item("long-request-id", "LONG-ID-1", request_id="R" * 128),
        Item("already-at-target", "SAME-1", target="49.99", status="NO_CHANGE", posts=0),
        Item("price-changed", "CHANGED-1", expected_current_price="59.99", status="REJECTED",
             code="PRICE_CHANGED_SINCE_APPROVAL", posts=0),
        Item("too-many-decimals", "PRECISION-1", target="42.999", status="REJECTED", code="INVALID_ARGUMENT", posts=0),
        Item("listing-missing", "MISSING-1", behavior="missing", status="FAILED", posts=0),
        Item("read-recovers", "FLAKY-1", behavior="flaky_read"),
        Item("submit-invalid", "INVALID-1", behavior="invalid", status="REJECTED"),
        Item("submit-refused-with-code", "REFUSED-1", behavior="refused", status="REJECTED",
             code="PRICE_UPDATE_REJECTED"),
        Item("shop-disabled", "DISABLED-1", behavior="shop_disabled", status="FAILED", code="UPSTREAM_FORBIDDEN", posts=0),
        Item("issue-after-submit", "ISSUE-1", behavior="issue", status="REJECTED"),
        Item("never-effective", "STUCK-1", behavior="stuck", status="UNKNOWN", code="PRICE_VERIFICATION_TIMEOUT"),
        Item("submit-timeout-but-effective", "TIMEOUT-1", behavior="post_timeout"),
        Item("submit-502-but-effective", "GATEWAY-1", behavior="post_502"),
        Item("delivered-twice", "DUP-1", copies=2),
        Item("receiver-busy-once", "ACK-RETRY-1", behavior="ack_50001"),
        Item("receiver-500-once", "ACK-500-1", behavior="ack_500"),
        Item("same-sku-first", "QUEUE-1", target="45.49"),
        Item("same-sku-second", "QUEUE-1", target="39.99"),
    ]
    for i, item in enumerate(items):
        item.request_id = item.request_id or f"SPECIAL-{i:02}"
    return items


def bad(reference: Item) -> list[BadMessage]:
    """reference 是一条已正常投递的任务，用来构造编号冲突。"""
    ok = Item("template", "BAD-1", request_id="BAD-TEMPLATE")
    key, _ = ok.message()

    def body(request_id, **changes):
        return json.dumps({**ok.value(), "request_id": request_id, **changes}, ensure_ascii=False).encode()

    ref_key, _ = reference.message()
    conflict = json.dumps({**reference.value(), "new_price": "11.11"}).encode()
    return [
        BadMessage("not-json", key, b"{not json", "INVALID_JSON"),
        BadMessage("no-request-id", key, body(" "), "INVALID_REQUEST_ID"),
        BadMessage("wrong-key", b"H4-A1|DE|OTHER", body("BAD-KEY"), "INVALID_KEY", "BAD-KEY"),
        BadMessage("price-as-number", key, body("BAD-NUMBER", new_price=42.99), "INVALID_FIELD_VALUE", "BAD-NUMBER"),
        BadMessage("unknown-field", key, body("BAD-FIELD", dry_run="true"), "INVALID_FIELDS", "BAD-FIELD"),
        BadMessage("approval-id-too-long", key, body("BAD-APPROVAL", approval_id="A" * 129), "INVALID_ARGUMENT", "BAD-APPROVAL"),
        BadMessage("unknown-shop", b"Z9-A1|DE|BAD-1", body("BAD-SHOP", shop="Z9-A1"), "UNSUPPORTED_SHOP", "BAD-SHOP"),
        BadMessage("request-id-conflict", ref_key, conflict, "REQUEST_ID_CONFLICT", reference.request_id),
    ]
