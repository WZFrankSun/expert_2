"""P3 adapter for the shared P1 notification queue. No local storage here."""

import asyncio
import json
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime

from .contract import InvalidMessage, Record, event_id


class NoticeConflict(RuntimeError):
    pass


class NoticeFailure(RuntimeError):
    pass


class NoticeUnknown(RuntimeError):
    pass


_REASONS = {
    "INVALID_KEY": "Kafka 消息键缺失或不匹配",
    "INVALID_JSON": "消息无法按 UTF-8 JSON 解析",
    "MISSING_VALUE": "消息内容缺失",
    "INVALID_OBJECT": "消息顶层必须为对象",
    "INVALID_REQUEST_ID": "请求编号无效或重复",
    "INVALID_FIELDS": "缺少必填字段或包含未约定字段",
    "INVALID_FIELD_VALUE": "字段类型或内容错误",
    "DUPLICATE_FIELD": "消息包含重复字段",
    "INVALID_MARKETPLACE": "站点格式错误",
    "INVALID_AMOUNT": "金额格式错误",
    "INVALID_ARGUMENT": "商品参数无效",
    "UNSUPPORTED_SHOP": "店铺未配置",
    "UNSUPPORTED_MARKETPLACE": "站点未配置",
    "REQUEST_ID_CONFLICT": "请求编号与已有任务冲突",
}


def event_fields(record: Record, error: InvalidMessage, now: float) -> dict:
    # Never forward an exception string or fields copied from the raw payload.
    code = error.code if error.code in _REASONS else "INVALID_MESSAGE"
    return {
        "event_id": event_id(record),
        "source": "P3",
        "event_type": "KAFKA_MESSAGE_ERROR",
        "request_id": error.request_id,
        "error_code": code,
        "error_message": _REASONS.get(code, "消息不符合调价协议"),
        "failed_at": datetime.fromtimestamp(now, UTC).isoformat(),
    }


class EventStore:
    def __init__(self, enqueue: Callable, *, event_factory: Callable, executor: ThreadPoolExecutor | None = None):
        self._event_factory = event_factory
        self._enqueue = enqueue
        self._executor = executor

    def save_isolated(self, record: Record, error: InvalidMessage, now: float) -> bool:
        if error.request_id is None:
            raise ValueError("A reliable request ID is required")
        if record.timestamp_ms is None or record.timestamp_ms < 0:
            raise NoticeUnknown("Original event time unavailable")
        occurred_at = record.timestamp_ms / 1000
        fields = event_fields(record, error, occurred_at)
        payload = {key: fields[key] for key in ("event_id", "request_id", "error_code", "error_message", "failed_at")}
        fields.pop("failed_at")
        notice = self._event_factory(
            **fields, source_id=record.source.source_id, occurred_at=occurred_at,
            payload=json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode("utf-8"),
        )
        try:
            result = self._enqueue(notice)
        except TimeoutError:
            raise NoticeUnknown("Notice acknowledgement timed out") from None
        except OSError:
            raise NoticeFailure("Notice storage unavailable") from None
        if not isinstance(result, str):
            raise NoticeUnknown("Unexpected notice receipt")
        if result in ("STORED", "SPOOLED"):
            return True
        if result in ("DUPLICATE_DB", "DUPLICATE_SPOOL"):
            return False
        if result == "CONFLICT":
            raise NoticeConflict("Event identity conflict")
        if result in ("FAILED", "UNAVAILABLE", "INCOMPLETE"):
            raise NoticeFailure("Notice was not persisted")
        raise NoticeUnknown("Notice persistence unconfirmed")

    async def persist(self, record: Record, error: InvalidMessage, now: float) -> bool:
        loop = asyncio.get_running_loop()
        return await loop.run_in_executor(self._executor, self.save_isolated, record, error, now)
