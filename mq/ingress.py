"""Kafka isolation boundary. The caller retains ownership of offset commits."""

import asyncio
import base64
import json
import logging
from collections.abc import Awaitable, Callable
from concurrent.futures import ThreadPoolExecutor
from time import time

from pricing.store import RequestConflict
from pricing.workflow import PricingWorkflow

from .contract import InvalidMessage, Record, decode
from .events import EventStore, event_fields

_LOG = logging.getLogger(__name__)


def _encoded(raw: bytes | None) -> str | None:
    return None if raw is None else base64.b64encode(raw).decode("ascii")


class Dlq:
    def __init__(self, send_and_wait: Callable[[bytes, bytes], Awaitable[None]], *, max_bytes: int):
        """The transport must await broker ACK and raise on missing or uncertain ACK."""
        self._send_and_wait = send_and_wait
        self._max_bytes = max_bytes

    async def publish(self, record: Record, error: InvalidMessage) -> None:
        stamp = record.timestamp_ms
        fields = event_fields(record, error, stamp / 1000 if stamp is not None and stamp >= 0 else time())
        key = fields["event_id"].encode("ascii")
        payload = json.dumps({
            **fields,
            "original_topic": record.source.topic,
            "original_partition": record.partition,
            "original_offset": record.offset,
            "encoding": "base64",
            "original_key": _encoded(record.key),
            "original_value": _encoded(record.value),
        }, ensure_ascii=False, separators=(",", ":")).encode("utf-8")
        # Payload budget excludes broker framing, reserved by the transport.
        if len(key) + len(payload) > self._max_bytes:
            _LOG.error("kafka_dlq_oversize event_id=%s", fields["event_id"])
            raise OverflowError("DLQ record exceeds payload budget")
        await self._send_and_wait(key, payload)


async def isolate(record: Record, error: InvalidMessage, dlq: Dlq, events: EventStore) -> None:
    """Return only once all required durable writes have been acknowledged."""
    now = time()
    fields = event_fields(record, error, now)
    await dlq.publish(record, error)
    _LOG.info("kafka_dlq_ack event_id=%s code=%s", fields["event_id"], fields["error_code"])
    if error.request_id is None:
        _LOG.error("kafka_unidentified_message event_id=%s code=%s", fields["event_id"], fields["error_code"])
        return
    await events.persist(record, error, now)


class Ingress:
    """Handle a single delivery, leaving offset ownership with the caller."""

    def __init__(self, workflow: PricingWorkflow, dlq: Dlq, events: EventStore, *, executor: ThreadPoolExecutor):
        self._workflow = workflow
        self._dlq = dlq
        self._events = events
        self._executor = executor

    async def handle(self, record: Record) -> str:
        try:
            task = decode(record)
        except InvalidMessage as error:
            await isolate(record, error, self._dlq, self._events)
            return "ISOLATED"

        try:
            loop = asyncio.get_running_loop()
            state = await loop.run_in_executor(self._executor, self._workflow.enqueue, task)
        except RequestConflict:
            error = InvalidMessage("REQUEST_ID_CONFLICT", task.request_id)
            await isolate(record, error, self._dlq, self._events)
            return "ISOLATED"
        return "ENQUEUED" if state.newly_enqueued else "DUPLICATE"
