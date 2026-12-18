"""Partition-local progress and fair single-record polling."""
import asyncio
import logging
from dataclasses import dataclass

from .contract import Record

TP = tuple[str, int]


class LostOwnership(Exception):
    """The broker no longer recognizes this assignment."""


class ManualIntervention(Exception):
    """Authorization, configuration or offset requires operator review."""


class DatabaseUnavailable(Exception):
    """Confirmed outage of the shared database, not local lock contention."""


@dataclass
class Backoff:
    failures: int = 0
    retry_at: float = 0

    def fail(self, now, scope):
        self.retry_at = now + (2, 5, 10, 30)[min(self.failures, 3)]
        self.failures += 1
        if self.failures == 3:
            logging.getLogger("mq.consumer").critical("consumer_unavailable scope=%s", scope)

    def recover(self, scope):
        if self.failures:
            logging.getLogger("mq.consumer").info("consumer_recovered scope=%s", scope)
        self.failures = 0
        self.retry_at = 0


@dataclass
class Partition(Backoff):
    epoch: int = 0
    phase: str = "ASSIGNED"
    record: Record | None = None
    completed: int | None = None
    confirmed: int | None = None
    deadline: float | None = None
    reason: str | None = None


class FairPoll:
    """Adapter fetch must limit each call to one record across all candidates."""

    def __init__(self):
        self._active = {}
        self._revision = 0

    def pause(self, tp: TP):
        if tp in self._active:
            self._revision += 1
            self._active.pop(tp)

    def resume(self, tp: TP):
        if tp not in self._active:
            self._revision += 1
            self._active[tp] = None

    async def fetch(self, parts: tuple[TP, ...], timeout_ms: int) -> Record | None:
        raise NotImplementedError

    async def poll(self, timeout_ms: int) -> Record | None:
        revision = self._revision
        for tp in tuple(self._active):
            if tp not in self._active:
                continue
            self._active.pop(tp)
            self._active[tp] = None
            record = await self.fetch((tp,), 0)
            if record is not None or revision != self._revision:
                return record
        if self._active:
            return await self.fetch(tuple(self._active), timeout_ms)
        # An empty getmany selection can mean all assigned partitions.
        await asyncio.sleep(timeout_ms / 1000)
        return None
