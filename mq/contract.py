"""Decode the V2.0 wire format without broker or storage dependencies."""

import json
import re
from dataclasses import dataclass

from pricing.contract import PricingTask, TargetError


@dataclass(frozen=True)
class Source:
    source_id: str
    topic_instance_id: str
    topic: str

    def __post_init__(self):
        for part in (self.source_id, self.topic_instance_id, self.topic):
            if not isinstance(part, str) or not re.fullmatch(r"[a-zA-Z0-9._-]+", part):
                raise ValueError("Invalid Kafka event namespace")


@dataclass(frozen=True)
class Record:
    source: Source
    partition: int
    offset: int
    key: bytes | None
    value: bytes | None
    timestamp_ms: int | None = None


def event_id(record: Record) -> str:
    if any(type(n) is not int or n < 0 for n in (record.partition, record.offset)):
        raise ValueError("Invalid Kafka record position")
    source = record.source
    return (f"v1:{source.source_id}:{source.topic_instance_id}:{source.topic}:"
            f"{record.partition}:{record.offset}")


class InvalidMessage(ValueError):
    def __init__(self, code: str, request_id: str | None):
        super().__init__(code)
        self.code = code
        self.request_id = request_id


_REQUIRED = {"request_id", "approval_id", "operator_id", "shop", "seller_sku", "marketplace", "new_price"}
_ALLOWED = _REQUIRED | {"expected_current_price", "reason"}


class _Object(dict):
    """Keep duplicate names until the top-level request identity is checked."""

    def __init__(self, pairs):
        super().__init__()
        self.duplicates = set()
        for key, value in pairs:
            if key in self:
                self.duplicates.add(key)
            self[key] = value


def _reject_constant(_: str):
    raise ValueError("Non-JSON numeric constant")


def _valid_text(value: object) -> bool:
    # Escaped lone surrogates can survive JSON parsing but cannot be sent as UTF-8.
    return isinstance(value, str) and bool(value.strip()) and not re.search(r"[\ud800-\udfff]", value)


def decode(record: Record) -> PricingTask:
    if record.value is None:
        raise InvalidMessage("MISSING_VALUE", None)
    try:
        data = json.loads(record.value.decode("utf-8"), object_pairs_hook=_Object,
                          parse_constant=_reject_constant)
    except (ValueError, RecursionError):
        raise InvalidMessage("INVALID_JSON", None) from None
    if not isinstance(data, _Object):
        raise InvalidMessage("INVALID_OBJECT", None)

    request_id = data.get("request_id")
    if "request_id" in data.duplicates or not _valid_text(request_id) or len(request_id) > 128:
        raise InvalidMessage("INVALID_REQUEST_ID", None)
    if data.duplicates:
        raise InvalidMessage("DUPLICATE_FIELD", request_id)
    if not _REQUIRED <= data.keys() <= _ALLOWED:
        raise InvalidMessage("INVALID_FIELDS", request_id)
    if not all(_valid_text(value) for value in data.values()):
        raise InvalidMessage("INVALID_FIELD_VALUE", request_id)
    if not re.fullmatch("[A-Z]{2}", data["marketplace"]):
        raise InvalidMessage("INVALID_MARKETPLACE", request_id)

    try:
        task, _, _ = PricingTask(**data).normalized()
    except TargetError as error:
        raise InvalidMessage(error.code, request_id) from None
    except ValueError:
        raise InvalidMessage("INVALID_AMOUNT", request_id) from None

    # The producer uses the public shop code and country, before internal ID mapping.
    expected_key = f"{task.shop}|{task.marketplace}|{task.seller_sku}".encode("utf-8")
    if not record.key or record.key != expected_key:
        raise InvalidMessage("INVALID_KEY", request_id)
    return task
