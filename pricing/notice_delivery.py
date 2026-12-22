"""Bounded notice delivery. The worker never consumes Kafka or invokes pricing."""
import logging
from .db.errors import DB_ERRORS
from threading import BoundedSemaphore, Lock

import anyio

from integrations.exception_http import ExceptionHttpClient
from .notice_store import NoticeStore

_LOG = logging.getLogger(__name__)
_DELAYS = (2, 5, 10)


class NoticeWorker:
    def __init__(self, store: NoticeStore, source_id: str, client: ExceptionHttpClient, *, concurrency: int = 2):
        if concurrency < 1:
            raise ValueError("Positive notice concurrency required")
        self.store = store
        self.source_id = source_id
        self.client = client
        self.concurrency = concurrency
        self.slots = BoundedSemaphore(concurrency)
        self.pending = {}
        self.lock = Lock()

    def run_once(self, now: float) -> bool:
        if not self.slots.acquire(blocking=False):
            return False
        try:
            with self.lock:
                if self.pending:
                    token = next(iter(self.pending))
                    self._flush(token)
                    return True
            with self.store.lock:
                lease = self.store.claim_due(self.source_id, now)
                if lease is None:
                    return False
                self.store.active.add(lease.token)
            try:
                result = self.client.send(lease.event.payload)
                finished = self.store.clock()
                error = None if result.delivered else (result.error or "UNCONFIRMED")
                due = None
                if error and result.retryable and not lease.manual and lease.attempt <= len(_DELAYS):
                    due = result.retry_at if result.retry_at is not None else finished + _DELAYS[lease.attempt - 1]
            except Exception:
                finished, error, due = self.store.clock(), "CLIENT_ERROR", None
            with self.lock:
                self.pending[lease.token] = (lease, finished, error, due)
                self._flush(lease.token)
            return True
        except DB_ERRORS:
            _LOG.error("Notice storage unavailable")
            return False
        finally:
            self.slots.release()

    def _flush(self, token):
        lease, finished, error, due = self.pending[token]
        if self.store.finish(lease, finished, error, due) and error and due is None:
            _LOG.error("Notice delivery requires manual attention")
        del self.pending[token]
        with self.store.lock:
            self.store.active.discard(token)

    async def run(self) -> None:
        limiter = anyio.CapacityLimiter(self.concurrency)

        async def consume():
            while True:
                worked = await anyio.to_thread.run_sync(
                    lambda: self.run_once(self.store.clock()), limiter=limiter,
                )
                if not worked:
                    await anyio.sleep(0.25)

        async with anyio.create_task_group() as group:
            for _ in range(self.concurrency):
                group.start_soon(consume)
