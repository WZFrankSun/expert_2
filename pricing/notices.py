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


# P1 system events. The fault journal is the durable fact; each transition maps to one event_id.
_DOMAINS = {"GET": "刊登接口读取", "POST": "刊登接口改价", "RESULT": "结果回传接口", "DB": "业务数据库"}
_CAUSES = {"5XX": ("UPSTREAM_5XX", "连续服务端错误"), "TIMEOUT": ("TIMEOUT", "连续网络超时"),
           "AUTH": ("AUTH_FAILED", "鉴权失效"), "DB_ERROR": ("STORAGE_ERROR", "读写失败")}
_TRANSITIONS = {"OPENED", "RECOVERED", "PAUSE_LIMIT", "RATE_LIMITED"}


class SystemEvents:
    def __init__(self, source_id: str):
        if not isinstance(source_id, str) or not source_id.strip():
            raise ValueError("System notices require a source_id")
        self.source_id = source_id

    def capture(self, domain: str, transition: str, at: float, *,
                failures: int | None = None, outcome: str | None = None) -> NoticeEvent:
        from datetime import UTC, datetime

        if domain not in _DOMAINS or transition not in _TRANSITIONS:
            raise ValueError("Unsupported system transition")
        at = float(at)
        label = _DOMAINS[domain]
        event_type = "SYSTEM_RECOVERY" if transition == "RECOVERED" else "SYSTEM_FAULT"
        if transition == "OPENED":
            code, cause = _CAUSES.get(outcome, ("FAULT", "故障"))
            message = f"{label}{cause}，已进入保护" + (f"（连续 {failures} 次）" if failures else "")
        elif transition == "RECOVERED":
            code, message = "RECOVERED", f"{label}已恢复"
        elif transition == "PAUSE_LIMIT":
            code, message = "PAUSE_LIMIT", f"{label}故障累计暂停达到上限，需人工处理"
        else:
            code, message = "RATE_LIMITED", f"{label}触发限流"
        event_id = f"v1:{self.source_id}:p1:{domain}:{transition}:{at!r}"
        body = {
            "event_id": event_id, "event_type": event_type, "request_id": None,
            "error_code": f"{domain}_{code}", "error_message": message,
            "failed_at": datetime.fromtimestamp(at, UTC).isoformat(),
            "domain": domain, "failures": failures,
        }
        return NoticeEvent(
            event_id, "P1", self.source_id, event_type, None, at, body["error_code"], message,
            json.dumps(body, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
        )


def system_transitions(journal: list[dict]):
    """Yield (domain, transition, at, extra) once per transition. Repeats inside a cycle merge."""
    opened, last = {}, {}
    for entry in journal:
        domain, state, outcome = entry["domain"], entry["state"], entry["outcome"]
        if domain not in _DOMAINS:
            continue
        if outcome == "RECONCILE_REQUIRED":
            yield domain, "PAUSE_LIMIT", entry["at"], {}
        elif state["opened_at"] is not None and opened.get(domain) is None:
            yield domain, "OPENED", state["opened_at"], {"failures": state["failures"], "outcome": state["outcome"]}
        elif state["opened_at"] is None and opened.get(domain) is not None:
            yield domain, "RECOVERED", entry["at"], {}
        elif outcome == "429" and state["opened_at"] is None and last.get(domain) != "429":
            yield domain, "RATE_LIMITED", entry["at"], {}
        opened[domain] = state["opened_at"]
        last[domain] = outcome


class SystemNoticePublisher:
    """Hand unsaved transitions to the shared ingress. Never observes faults itself (no recursion)."""

    def __init__(self, faults, ingress: NoticeIngress, events: SystemEvents):
        self.faults = faults
        self.ingress = ingress
        self.events = events
        self.saved = 0
        self.seen = -1
        self.spooled = True  # A restart may find spooled notices from the previous process.

    def flush(self) -> int:
        import logging

        log = logging.getLogger(__name__)
        with self.faults.lock:
            if self.faults.unsafe:
                return 0
            journal = list(self.faults.events)
        count = 0
        if len(journal) != self.seen:
            pending = list(system_transitions(journal))[self.saved:]
            for domain, transition, at, extra in pending:
                event = self.events.capture(domain, transition, at, **extra)
                try:
                    receipt = self.ingress.save(event)
                except Exception as exc:
                    log.error("System notice not saved error=%s", type(exc).__name__)
                    break
                if receipt == SaveReceipt.CONFLICT:
                    log.critical("System notice identity conflict; original kept")
                elif not receipt.reliable:
                    log.error("System notice not saved receipt=%s", receipt)
                    break
                else:
                    count += 1
                self.spooled |= receipt in (SaveReceipt.SPOOLED, SaveReceipt.DUPLICATE_SPOOL)
                self.saved += 1
            else:
                self.seen = len(journal)
        if self.spooled:
            try:
                self.ingress.reconcile(self.events.source_id)
                self.spooled = any(self.ingress.files.root.glob("*.pending"))
            except Exception as exc:
                log.error("System notice reconcile failed error=%s", type(exc).__name__)
        return count
