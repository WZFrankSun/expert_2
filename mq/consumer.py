"""Single poll owner with independent, serial partition workers."""
import asyncio
import logging
import sqlite3
from concurrent.futures import ThreadPoolExecutor
from contextlib import AsyncExitStack, closing
from itertools import count
from time import monotonic, time

from pricing.store import InvalidStoredRequest

from .events import EventStore, NoticeConflict
from .health import Health, write_snapshot
from .ingress import Ingress
from .kafka import KafkaDlq, KafkaTransport
from .partitions import (
    Backoff, DatabaseUnavailable, LostOwnership, ManualIntervention, Partition, TP,
)

_LOG = logging.getLogger(__name__)
_MANUAL = (ManualIntervention, PermissionError, NoticeConflict, InvalidStoredRequest,
           ValueError, OverflowError)


class ConsumerLoop:
    def __init__(self, transport, ingress, *, probe, health=None, clock=monotonic, drain_timeout=10):
        self.transport = transport
        self.ingress = ingress
        self.clock = clock
        self.probe = probe
        self.health = health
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
        if self.health:
            self.health.record("REBALANCE", time())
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
                if self.health and outcome != "ISOLATED":
                    self.health.record(outcome, time())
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
            if self.health:
                self.health.record("FAILED" if state.completed is None else "COMMIT_FAILED", time())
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


class _MeasuredDlq:
    def __init__(self, dlq, health):
        self.dlq = dlq
        self.health = health

    async def publish(self, record, error):
        try:
            await self.dlq.publish(record, error)
        except Exception:
            self.health.record("DLQ_FAILED", time())
            raise
        self.health.record("DLQ_ACK", time())


def _shared_notices(settings):
    # Supplied by P1. There is deliberately no in-memory or local fallback.
    from pricing.notice_store import NoticeStore
    from pricing.notices import NoticeEvent, NoticeIngress

    store = NoticeStore(settings.db_path)
    return NoticeIngress(store, settings.spool_dir, settings.volume_id), NoticeEvent


async def _cancel(task):
    if task is not None:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)


class KafkaRuntime:
    """One runtime per service lease. No network activity during app construction."""

    def __init__(self, settings, *, notices=None, sender=None):
        if sender is not None and notices is None:
            raise ValueError("A sender requires its shared notice ingress")
        self.settings = settings
        self.workflow = None
        self.health = Health(source_id=settings.kafka.source.source_id)
        self.notices = notices
        self.sender = sender
        self._registered = dict(settings.registered_offsets)
        self._task = None
        self._stopping = False

    def bind(self, workflow):
        if self.workflow is not None and self.workflow is not workflow:
            raise ValueError("Kafka must share the pricing workflow")
        if workflow.service.store.path.resolve() != self.settings.db_path.resolve():
            raise ValueError("Kafka and workflow must share the database")
        self.workflow = workflow

    def _registration(self, tp):
        cfg = self.settings.kafka
        if tp[0] == cfg.source.topic and tp[1] in self._registered:
            return cfg.source
        return None

    def _probe(self):
        uri = self.settings.db_path.resolve().as_uri() + "?mode=rw"
        with closing(sqlite3.connect(uri, uri=True, timeout=1)) as db:
            db.execute("BEGIN IMMEDIATE")
            db.rollback()
        return True

    def _refresh(self):
        source = self.settings.kafka.source.source_id
        ingress, _ = self.notices
        ingress.files.check()
        ingress.reconcile(source)
        return ingress.store.backlog(source)

    async def _io(self, func, *args):
        return await asyncio.get_running_loop().run_in_executor(self._pool, func, *args)

    async def _persist(self):
        try:
            await self._io(write_snapshot, self.settings.db_path, self.health.snapshot(time()))
        except (OSError, sqlite3.Error):
            if self.health.storage_ok:
                _LOG.error("kafka_snapshot_unavailable")
            self.health.storage_ok = False
        else:
            self.health.storage_ok = True

    async def _observe(self, loop):
        while True:
            try:
                counts = await self._io(self._refresh)
            except (OSError, sqlite3.Error):
                if not loop._database.failures:
                    loop._database.fail(loop.clock(), "database")
                    for tp in loop.states:
                        loop.transport.pause(tp)
            else:
                self.health.backlog(pending=counts.get("PENDING", 0) + counts.get("SENDING", 0),
                                    failed=counts.get("FAILED", 0), oldest_at=None, unique_dlq=None)
            await self.health.sample(loop, running=not loop._blocked and not loop._poll_error.failures,
                                     database_ok=not loop._database.failures,
                                     authenticated=not loop._blocked)
            await self._persist()
            await asyncio.sleep(5)

    async def _probe_dependencies(self):
        await self._io(self._refresh)
        return await self._io(self._probe)

    async def _session(self):
        cfg = self.settings.kafka
        if self.notices is None:
            self.notices = _shared_notices(self.settings)
        notices, factory = self.notices
        await self._io(self._refresh)
        events = EventStore(notices.save, event_factory=factory, executor=self._pool)
        async with AsyncExitStack() as stack:
            if self.sender is not None:
                stack.push_async_callback(_cancel, asyncio.create_task(self.sender.run()))
            dlq = KafkaDlq(cfg, max_bytes=1_000_000)
            stack.push_async_callback(dlq.stop)
            await dlq.start()
            ingress = Ingress(self.workflow, _MeasuredDlq(dlq, self.health), events, executor=self._pool)
            transport = KafkaTransport(cfg, registered_source=self._registration)
            stack.push_async_callback(transport.stop)
            loop = ConsumerLoop(transport, ingress, probe=self._probe_dependencies, health=self.health)
            await transport.start(loop)
            observer = asyncio.create_task(self._observe(loop))
            try:
                await loop.run()
            finally:
                await _cancel(observer)
                await _cancel(loop._probe_task)
                # Revoke fenced late completions. Wait for writes before releasing the DB lease.
                await asyncio.gather(*tuple(loop._workers.values()), return_exceptions=True)

    async def _serve(self):
        self._pool = ThreadPoolExecutor(max_workers=4, thread_name_prefix="kafka-store")
        retry = Backoff()
        try:
            while not self._stopping:
                try:
                    await self._session()
                    return
                except Exception as exc:
                    self.health.observe(time(), {}, running=False, last_poll=self.health.last_poll)
                    if not (getattr(exc, "retriable", False)
                            or isinstance(exc, (TimeoutError, sqlite3.OperationalError))):
                        _LOG.error("kafka_runtime_unavailable reason=%s", type(exc).__name__)
                        return
                    retry.fail(monotonic(), "kafka_start")
                    await self._persist()
                    await asyncio.sleep(max(0, retry.retry_at - monotonic()))
        finally:
            self.health.observe(time(), {}, running=False, last_poll=self.health.last_poll)
            try:
                await self._persist()
            finally:
                await asyncio.to_thread(self._pool.shutdown)

    async def run(self):
        if self._stopping:
            return
        self._task = asyncio.create_task(self._serve())
        await asyncio.shield(self._task)

    async def drain(self):
        self._stopping = True
        await _cancel(self._task)
