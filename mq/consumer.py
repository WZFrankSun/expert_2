"""Single poll owner with independent, serial partition workers."""
import asyncio
import logging
from itertools import count
from time import monotonic

from pricing.store import InvalidStoredRequest

from .events import NoticeConflict
from .partitions import (
    Backoff, DatabaseUnavailable, LostOwnership, ManualIntervention, Partition, TP,
)

_LOG = logging.getLogger(__name__)
_MANUAL = (ManualIntervention, PermissionError, NoticeConflict, InvalidStoredRequest,
           ValueError, OverflowError)


class ConsumerLoop:
    def __init__(self, transport, ingress, *, probe, clock=monotonic, drain_timeout=10):
        self.transport = transport
        self.ingress = ingress
        self.clock = clock
        self.probe = probe
        self.drain_timeout = drain_timeout
        self.states: dict[TP, Partition] = {}
        self._epochs = count(1)
        self._workers = {}
        self._database = Backoff()
        self._probe_task = None
        self._poll_error = Backoff()
        self._blocked = False

    def owns(self, tp, epoch):
        state = self.states.get(tp)
        return (state is not None and state.epoch == epoch
                and (state.deadline is None or self.clock() < state.deadline))

    def _ready(self, tp, state):
        return (state.phase == "ASSIGNED" and tp not in self._workers
                and not self._database.failures and not self._blocked)

    async def assigned(self, parts: set[TP]) -> None:
        for tp in sorted(parts):
            if tp in self.states:
                continue
            state = self.states[tp] = Partition(epoch=next(self._epochs))
            if self._ready(tp, state):
                self.transport.resume(tp)
            else:
                self.transport.pause(tp)

    def lost(self, parts: set[TP]) -> None:
        for tp in parts:
            state = self.states.pop(tp, None)
            if state:
                state.phase = "LOST"
                self.transport.pause(tp)

    async def revoked(self, parts: set[TP]) -> None:
        deadline = self.clock() + self.drain_timeout
        draining = {tp: self.states[tp] for tp in parts if tp in self.states}
        for tp, state in draining.items():
            state.phase = "DRAINING"
            state.deadline = deadline
            self.transport.pause(tp)
        pending = [self._workers[tp] for tp in draining if tp in self._workers]
        try:
            if pending:
                await asyncio.wait(pending, timeout=max(0, deadline - self.clock()))
        finally:
            # A timed-out thread can still write. Keep its slot until it exits.
            self.lost({tp for tp, s in draining.items() if self.states.get(tp) is s})

    def _start(self, tp, state):
        self.transport.pause(tp)
        state.phase = "COMMITTING" if state.completed is not None else "PROCESSING"
        self._workers[tp] = asyncio.create_task(self._process(tp, state))

    async def _process(self, tp, state):
        try:
            if not self.owns(tp, state.epoch) or state.deadline is not None:
                return
            if self._database.failures and state.completed is None:
                state.phase = "BACKOFF"
                return
            if state.completed is None:
                outcome = await self.ingress.handle(state.record)
                if not self.owns(tp, state.epoch):
                    return
                if outcome not in ("ENQUEUED", "DUPLICATE", "ISOLATED"):
                    raise ManualIntervention()
                state.completed = state.record.offset + 1
                if state.deadline is None:
                    state.phase = "COMMITTING"
                await self.transport.commit(tp, state.completed, state.epoch)
            else:
                # A missing ACK does not imply the commit failed.
                saved, start, end = await self.transport.positions(tp)
                if not self.owns(tp, state.epoch):
                    return
                if (saved is None or not start <= saved <= state.completed <= end
                        or (state.confirmed is not None and saved < state.confirmed)):
                    raise ManualIntervention()
                if saved < state.completed:
                    await self.transport.commit(tp, state.completed, state.epoch)
            if self.owns(tp, state.epoch):
                state.confirmed = state.completed
                state.record = state.completed = state.reason = None
                state.recover(tp)
                if state.deadline is None:
                    state.phase = "ASSIGNED"
        except LostOwnership:
            if self.owns(tp, state.epoch):
                self.lost({tp})
        except Exception as error:
            if not self.owns(tp, state.epoch) or state.deadline is not None:
                return
            state.reason = type(error).__name__
            if isinstance(error, _MANUAL):
                state.phase = "MANUAL"
                _LOG.error("partition_manual tp=%s reason=%s", tp, state.reason)
            else:
                state.phase = "BACKOFF"
                state.fail(self.clock(), tp)
                if isinstance(error, DatabaseUnavailable) and not self._database.failures:
                    self._database.fail(self.clock(), "database")
                    for part in self.states:
                        self.transport.pause(part)
        finally:
            self._workers.pop(tp)

    async def _check_database(self):
        try:
            healthy = await self.probe()
        except _MANUAL:
            self._blocked = True
            _LOG.critical("database_manual")
            return
        except Exception:
            healthy = False
        if healthy:
            self._database.recover("database")
        else:
            self._database.fail(self.clock(), "database")

    async def step(self, timeout_ms=0):
        now = self.clock()
        if self._blocked or now < self._poll_error.retry_at:
            await asyncio.sleep(timeout_ms / 1000)
            return
        if self._database.failures and now >= self._database.retry_at:
            if self._probe_task is None or self._probe_task.done():
                self._probe_task = asyncio.create_task(self._check_database())
        eligible = {}
        for tp, state in self.states.items():
            if self._ready(tp, state):
                self.transport.resume(tp)
                eligible[tp] = state
            elif (state.phase == "BACKOFF" and now >= state.retry_at
                  and (state.completed is not None or not self._database.failures)):
                self._start(tp, state)
        try:
            record = await self.transport.poll(timeout_ms)
        except _MANUAL:
            self._blocked = True
            _LOG.critical("poll_manual")
            return
        except Exception:
            self._poll_error.fail(self.clock(), "poll")
            return
        self._poll_error.recover("poll")
        if record is None:
            return
        tp = (record.source.topic, record.partition)
        state = eligible.get(tp)
        if state is None or self.states.get(tp) is not state:
            return
        state.record = record
        if state.confirmed is not None and record.offset < state.confirmed:
            self.transport.pause(tp)
            state.phase = "MANUAL"
            state.reason = "OffsetRegression"
            _LOG.error("partition_manual tp=%s reason=OffsetRegression", tp)
        elif self._database.failures:
            state.phase = "BACKOFF"
        else:
            self._start(tp, state)

    async def run(self) -> None:
        try:
            while True:
                await self.step(100)
                await asyncio.sleep(0)
        finally:
            await self.revoked(set(self.states))
