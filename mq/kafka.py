"""aiokafka boundary. Broker ACLs must forbid auto-creation of topics."""
import asyncio
import logging
from time import monotonic

from aiokafka import (
    AIOKafkaConsumer, AIOKafkaProducer, ConsumerRebalanceListener, TopicPartition,
    errors,
)

from .contract import Record
from .ingress import Dlq
from .partitions import Backoff, FairPoll, LostOwnership, ManualIntervention, TP

_LOG = logging.getLogger(__name__)
_POSITION = (errors.NoOffsetForPartitionError, errors.OffsetOutOfRangeError)
_FENCED = (errors.IllegalGenerationError, errors.UnknownMemberIdError,
           errors.CommitFailedError, errors.RebalanceInProgressError, errors.IllegalStateError)
_FATAL = (errors.AuthenticationFailedError, errors.SaslAuthenticationFailed,
          errors.GroupAuthorizationFailedError, errors.TopicAuthorizationFailedError,
          errors.ClusterAuthorizationFailedError, errors.AuthenticationMethodNotSupported)


class KafkaDlq(Dlq):
    def __init__(self, settings, *, max_bytes, timeout=10):
        self.producer = AIOKafkaProducer(**settings.client, enable_idempotence=True,
                                         acks="all", max_request_size=max_bytes + 1024)

        async def send(key, payload):
            async with asyncio.timeout(timeout):
                try:
                    await self.producer.send_and_wait(settings.dlq, value=payload, key=key)
                except _FATAL as exc:
                    raise ManualIntervention() from exc

        super().__init__(send, max_bytes=max_bytes)


    async def start(self):
        await self.producer.start()

    async def stop(self):
        await self.producer.stop()


class KafkaTransport(FairPoll, ConsumerRebalanceListener):
    def __init__(self, settings, *, registered_source, clock=monotonic):
        super().__init__()
        self.source = settings.source
        self.registered_source = registered_source
        self.clock = clock
        self.last_poll = clock()
        self.pending = {}
        self.drain_deadlines = {}
        self.consumer = AIOKafkaConsumer(
            **settings.client, group_id=settings.group, enable_auto_commit=False,
            auto_offset_reset="none", max_poll_records=1, max_poll_interval_ms=300000,
            rebalance_timeout_ms=60000, session_timeout_ms=30000, heartbeat_interval_ms=3000,
        )

    async def start(self, loop):
        self.loop = loop
        # Both topics must be provisioned by the administrator before startup.
        self.consumer.subscribe(topics=[self.source.topic], listener=self)
        await self.consumer.start()

    async def stop(self):
        await self.consumer.stop()

    def pause(self, tp):
        super().pause(tp)
        part = TopicPartition(*tp)
        if part in self.consumer.assignment():
            self.consumer.pause(part)

    def resume(self, tp):
        part = TopicPartition(*tp)
        if tp not in self.pending and part in self.consumer.assignment():
            self.consumer.resume(part)
            super().resume(tp)

    def _manual(self, tp, reason):
        self.pause(tp)
        self.pending.pop(tp, None)
        state = self.loop.states.get(tp)
        if state:
            state.phase = "MANUAL"
            state.reason = reason
        _LOG.error("kafka_manual tp=%s reason=%s", tp, reason)

    async def positions(self, tp: TP) -> tuple[int | None, int, int]:
        part = TopicPartition(*tp)
        try:
            async with asyncio.timeout(5):
                saved = await self.consumer.committed(part)
                start = await self.consumer.beginning_offsets([part])
                end = await self.consumer.end_offsets([part])
                return saved, start[part], end[part]
        except _FATAL + _POSITION as exc:
            raise ManualIntervention() from exc
        except _FENCED as exc:
            raise LostOwnership() from exc

    async def _validate(self, tp):
        retry = self.pending[tp]
        state = self.loop.states[tp]
        try:
            if self.registered_source(tp) != self.source or tp[0] != self.source.topic:
                raise ManualIntervention()
            saved, start, end = await self.positions(tp)
            if self.pending.get(tp) is not retry:
                return
            if saved is None or not start <= saved <= end:
                raise ManualIntervention()
            self.consumer.seek(TopicPartition(*tp), saved)
        except Exception as exc:
            if self.pending.get(tp) is not retry:
                return
            if isinstance(exc, (ManualIntervention, ValueError, PermissionError)):
                self._manual(tp, "SourceOrPositionInvalid")
            elif isinstance(exc, (LostOwnership, errors.IllegalStateError)):
                self.pending.pop(tp)
                self.loop.lost({tp})
            else:
                retry.fail(self.clock(), tp)
            return
        retry.recover(tp)
        self.pending.pop(tp)
        state.confirmed = saved
        state.phase = "ASSIGNED"
        # T7 resumes only once any previous generation's worker has exited.

    async def on_partitions_assigned(self, assigned):
        parts = set(map(tuple, assigned))
        for tp in parts:
            self.pending[tp] = Backoff()
            self.pause(tp)
        await self.loop.assigned(parts)
        for tp in parts:
            self.loop.states[tp].phase = "VALIDATING"
        await asyncio.gather(*(self._validate(tp) for tp in sorted(parts)))

    async def on_partitions_revoked(self, revoked):
        started = self.clock()
        parts = set(map(tuple, revoked))
        for tp in parts:
            self.pending.pop(tp, None)
        deadline = min(started + self.loop.drain_timeout, started + 59, self.last_poll + 299)
        budget = deadline - self.clock()
        if budget <= 0:
            self.loop.lost(parts)
            return
        self.drain_deadlines.update(dict.fromkeys(parts, deadline))
        try:
            async with asyncio.timeout(budget):
                await self.loop.revoked(parts)
        except TimeoutError:
            self.loop.lost(parts)
        finally:
            for tp in parts:
                self.drain_deadlines.pop(tp, None)

    async def commit(self, tp: TP, next_offset: int, epoch: int) -> None:
        part = TopicPartition(*tp)
        if not self.loop.owns(tp, epoch) or part not in self.consumer.assignment():
            raise LostOwnership()
        deadline = self.drain_deadlines.get(tp, self.loop.states[tp].deadline)
        remaining = self.last_poll + 299 - self.clock()
        if deadline is not None:
            remaining = min(remaining, deadline - self.clock())
        if remaining <= 0:
            raise LostOwnership()
        try:
            async with asyncio.timeout(min(3, remaining)):
                await self.consumer.commit({part: next_offset})
        except _FENCED as exc:
            if self.loop.owns(tp, epoch):
                self.loop.lost(set(self.loop.states))
            raise LostOwnership() from exc
        except _FATAL + _POSITION as exc:
            raise ManualIntervention() from exc

    async def poll(self, timeout_ms):
        due = [tp for tp, retry in self.pending.items()
               if retry.failures and retry.retry_at <= self.clock()]
        if due:
            await asyncio.gather(*(self._validate(tp) for tp in due))
        if not self._active:
            # Explicitly poll a paused partition to refresh the client's idle timer.
            paused = self.consumer.paused() & self.consumer.assignment()
            if paused:
                await self.fetch((tuple(next(iter(paused))),), 0)
            await asyncio.sleep(timeout_ms / 1000)
            return None
        return await super().poll(timeout_ms)

    async def fetch(self, parts, timeout_ms):
        epochs = {tp: self.loop.states[tp].epoch for tp in parts if tp in self.loop.states}
        self.last_poll = self.clock()
        try:
            batch = await self.consumer.getmany(
                *(TopicPartition(*tp) for tp in parts), timeout_ms=timeout_ms, max_records=1)
        except _POSITION as exc:
            target = exc.args[0]
            for part in target if isinstance(target, dict) else [target]:
                tp = tuple(part)
                if tp in self._active and self.loop.owns(tp, epochs.get(tp)):
                    self._manual(tp, "OffsetInvalid")
            return None
        except _FATAL as exc:
            raise ManualIntervention() from exc
        except _FENCED:
            self.loop.lost({tp for tp, epoch in epochs.items() if self.loop.owns(tp, epoch)})
            return None
        for part, messages in batch.items():
            if not messages:
                continue
            tp = tuple(part)
            state = self.loop.states.get(tp)
            if state is None or state.phase != "ASSIGNED":
                continue
            if state.epoch != epochs.get(tp) or tp not in self._active:
                # A getmany blocked on reassignment may advance the new cursor.
                if state.confirmed is not None:
                    self.consumer.seek(part, state.confirmed)
                continue
            if timeout_ms:
                # Put the winner first so T7 pause removes it and leaves its successor.
                while next(iter(self._active)) != tp:
                    head = next(iter(self._active))
                    self._active[head] = self._active.pop(head)
            msg = messages[0]
            return Record(self.source, part.partition, msg.offset, msg.key, msg.value, msg.timestamp)
        return None
