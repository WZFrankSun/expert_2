"""Local notice operations. An operator name provides audit attribution only."""
from .notice_store import NoticeStore


class NoticeAdmin:
    def __init__(self, store: NoticeStore, source_id: str):
        if not source_id.strip():
            raise ValueError("Configure NOTICE_SOURCE_ID or KAFKA_SOURCE_ID")
        self.store = store
        self.source_id = source_id

    def status(self, event_id: str) -> dict:
        return self.store.status(self.source_id, event_id)

    def failed(self) -> list[dict]:
        return self.store.failed(self.source_id)

    def history(self, event_id: str) -> list[dict]:
        return self.store.history(self.source_id, event_id)

    def resend(self, event_id: str, actor: str) -> None:
        if not actor.strip() or not actor.isprintable():
            raise ValueError("Operator required")
        self.store.request_resend(self.source_id, event_id, actor)
