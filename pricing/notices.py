"""Shared, immutable notification contract. Payload is already sanitized and encoded."""
import base64
import json
from dataclasses import asdict, dataclass, field
from enum import StrEnum
from math import isfinite


class SaveReceipt(StrEnum):
    STORED = "STORED"
    DUPLICATE_DB = "DUPLICATE_DB"
    UNAVAILABLE = "UNAVAILABLE"
    UNKNOWN = "UNKNOWN"
    CONFLICT = "CONFLICT"
    SPOOLED = "SPOOLED"
    DUPLICATE_SPOOL = "DUPLICATE_SPOOL"
    FAILED = "FAILED"
    INCOMPLETE = "INCOMPLETE"

    @property
    def reliable(self) -> bool:
        return self in {self.STORED, self.SPOOLED, self.DUPLICATE_DB, self.DUPLICATE_SPOOL}


@dataclass(frozen=True)
class NoticeEvent:
    event_id: str
    source: str
    source_id: str
    event_type: str
    request_id: str | None
    occurred_at: float
    error_code: str
    error_message: str
    payload: bytes = field(repr=False)

    def __post_init__(self):
        fields = [self.event_id, self.source_id, self.event_type, self.error_code, self.error_message]
        if self.source == "P3" or self.request_id is not None:
            fields.append(self.request_id)
        if self.source not in ("P1", "P3") or not all(isinstance(s, str) and s.strip() for s in fields):
            raise ValueError("Invalid notice identity")
        if type(self.occurred_at) not in (int, float) or not isfinite(self.occurred_at):
            raise ValueError("Invalid notice timestamp")
        if not isinstance(self.payload, bytes) or not self.payload:
            raise ValueError("Missing encoded notice")

    def encode(self) -> bytes:
        data = asdict(self)
        data["payload"] = base64.b64encode(self.payload).decode("ascii")
        data["occurred_at"] = float(self.occurred_at)
        return json.dumps(data, sort_keys=True, separators=(",", ":")).encode()

    @classmethod
    def decode(cls, raw: bytes) -> "NoticeEvent":
        data = json.loads(raw)
        if not isinstance(data, dict):
            raise ValueError("Invalid notice")
        data["payload"] = base64.b64decode(data["payload"], validate=True)
        return cls(**data)


class NoticeIngress:
    def __init__(self, store, directory, volume_id: str):
        from .durable import DurableFiles

        self.store = store
        self.files = DurableFiles(directory, volume_id)

    def save(self, event: NoticeEvent) -> SaveReceipt:
        from .notice_spool import save

        return save(self.store, self.files, event)

    def reconcile(self, source_id: str) -> int:
        from .notice_spool import reconcile

        return reconcile(self.store, self.files, source_id)
