import asyncio
import unittest
from unittest.mock import AsyncMock, Mock, patch

from aiokafka import TopicPartition, errors
from mq.partitions import LostOwnership, ManualIntervention

from mq.kafka import KafkaTransport, KafkaDlq
from mq.settings import load_kafka
from mq.consumer import ConsumerLoop


class KafkaTests(unittest.IsolatedAsyncioTestCase):
    def test_disabled(self):
        self.assertIsNone(load_kafka({}))

    async def asyncSetUp(self):
        self.env = dict(KAFKA_ENABLED="true", KAFKA_TOPIC="prices", KAFKA_GROUP_ID="test",
                        KAFKA_SOURCE_ID="test", KAFKA_TOPIC_INSTANCE_ID="instance",
                        KAFKA_DLQ_TOPIC="dead", KAFKA_BOOTSTRAP_SERVERS="localhost:9092",
                        KAFKA_LOCAL_TEST="true", KAFKA_SECURITY_PROTOCOL="PLAINTEXT")
        self.cfg = load_kafka(self.env)
        self.a, self.b = (TopicPartition("prices", i) for i in range(2))
        self.now = 0
        with patch("mq.kafka.AIOKafkaConsumer") as factory:
            self.transport = KafkaTransport(self.cfg, registered_source=lambda tp: self.cfg.source,
                                            clock=lambda: self.now)
            self.options = factory.call_args.kwargs
            self.client = factory.return_value
        self.client.assignment.return_value = {self.a, self.b}
        self.client.paused.return_value = set()
        self.client.start = AsyncMock()
        self.client.commit = AsyncMock()
        self.client.getmany = AsyncMock(return_value={})
        self.client.committed = AsyncMock(return_value=4)
        self.client.beginning_offsets = AsyncMock(return_value={self.a: 2, self.b: 2})
        self.client.end_offsets = AsyncMock(return_value={self.a: 8, self.b: 8})
        self.ingress = AsyncMock()
        self.ingress.handle.return_value = "ENQUEUED"
        self.loop = ConsumerLoop(self.transport, self.ingress, probe=AsyncMock(), drain_timeout=.06)
        await self.transport.start(self.loop)

    async def assign(self, *parts):
        await self.transport.on_partitions_assigned(set(parts))

    def message(self, part):
        return {part: [Mock(offset=4, key=b"k", value=b"v", timestamp=123)]}

    async def test_config_and_ack(self):
        self.assertFalse(self.options["enable_auto_commit"])
        self.assertEqual(self.options["auto_offset_reset"], "none")
        self.assertEqual(self.options["max_poll_records"], 1)
        for override in (dict(KAFKA_DLQ_TOPIC="prices"), dict(KAFKA_LOCAL_TEST="false"),
                         dict(KAFKA_SECURITY_PROTOCOL="SASL_SSL"),
                         dict(KAFKA_TOPIC="t" * 100)):  # 异常事件编号会超过数据库列宽
            with self.assertRaises(ValueError):
                load_kafka(self.env | override)
        with patch("mq.kafka.AIOKafkaProducer") as factory:
            dlq = KafkaDlq(self.cfg, max_bytes=4096)
            self.assertTrue(factory.call_args.kwargs["enable_idempotence"])
            self.assertEqual(factory.call_args.kwargs["acks"], "all")
            dlq.producer.send_and_wait = AsyncMock(side_effect=TimeoutError)
            with self.assertRaises(TimeoutError):
                await dlq._send_and_wait(b"id", b"raw")
            dlq.producer.send_and_wait.assert_awaited_once_with("dead", key=b"id", value=b"raw")

    async def test_missing_low_high_and_end(self):
        for offset in (None, 1, 9, 8):
            self.client.committed.return_value = offset
            await self.assign(self.a)
            if offset == 8:
                self.client.seek.assert_called_once_with(self.a, 8)
            else:
                self.assertEqual(self.loop.states[self.a].phase, "MANUAL")
                self.client.seek.assert_not_called()
            await self.transport.on_partitions_revoked({self.a})

    async def test_changed_instance(self):
        self.transport.registered_source = lambda tp: load_kafka(
            self.env | dict(KAFKA_TOPIC_INSTANCE_ID="new")).source
        await self.assign(self.a)
        self.client.seek.assert_not_called()
        self.assertEqual(self.loop.states[self.a].phase, "MANUAL")

    async def test_partition_position_error_is_local(self):
        await self.assign(self.a, self.b)
        self.client.getmany.side_effect = [
            errors.OffsetOutOfRangeError({self.a: 4}), self.message(self.b)]
        await self.loop.step()
        await self.loop.step()
        await asyncio.sleep(0)
        self.assertEqual(self.loop.states[self.a].phase, "MANUAL")
        self.client.commit.assert_awaited_once_with({self.b: 5})
        for call in self.client.getmany.await_args_list:
            self.assertEqual(call.kwargs["max_records"], 1)
            self.assertTrue(call.args)

    async def test_paused_liveness_and_auth(self):
        self.client.committed.return_value = None
        await self.assign(self.a)
        self.client.paused.return_value = {self.a}
        self.client.getmany.side_effect = errors.NoOffsetForPartitionError(self.a)
        await self.loop.step()
        self.client.getmany.assert_awaited_once_with(self.a, timeout_ms=0, max_records=1)
        self.client.getmany.side_effect = errors.AuthenticationFailedError()
        with self.assertRaises(ManualIntervention):
            await self.transport.poll(0)

    async def test_expired_poll_budget(self):
        await self.assign(self.a)
        epoch = self.loop.states[self.a].epoch
        self.now = 300
        with self.assertRaises(LostOwnership):
            await self.transport.commit(self.a, 5, epoch)
        await self.transport.on_partitions_revoked({self.a})
        self.client.commit.assert_not_called()

    async def test_network_commit_fenced(self):
        await self.assign(self.a)
        epoch = self.loop.states[self.a].epoch
        self.client.commit.side_effect = errors.IllegalGenerationError()
        for _ in range(2):
            with self.assertRaises(LostOwnership):
                await self.transport.commit(self.a, 5, epoch)
        self.client.commit.assert_awaited_once()

    async def test_poll_liveness_and_commit_fence(self):
        await self.assign(self.a, self.b)
        release, rejoined, waiting = asyncio.Event(), asyncio.Event(), asyncio.Event()
        beats = []

        async def slow(record):
            await release.wait()
            return "ENQUEUED"

        async def fetch(part, **kwargs):
            if part == self.b:
                waiting.set()
                await rejoined.wait()
            return self.message(part)

        async def heartbeat():
            while not rejoined.is_set():
                await asyncio.sleep(.005)
                beats.append(1)

        self.ingress.handle.side_effect = slow
        self.client.getmany.side_effect = fetch
        await self.loop.step()
        pending = asyncio.create_task(self.loop.step())
        await asyncio.wait_for(waiting.wait(), 1)
        background = asyncio.create_task(heartbeat())
        await asyncio.wait_for(self.transport.on_partitions_revoked({self.a, self.b}), .5)
        self.assertGreaterEqual(len(beats), 2)
        self.assertEqual(self.client.getmany.await_count, 2)
        await self.assign(self.a, self.b)
        release.set()
        rejoined.set()
        await pending
        await background
        self.client.commit.assert_not_called()
        self.client.seek.assert_called_with(self.b, 4)
        await self.loop.step()
        await asyncio.sleep(0)
        self.client.commit.assert_awaited_once()

    async def test_real_client_construction_without_connecting(self):
        transport = KafkaTransport(self.cfg, registered_source=lambda tp: self.cfg.source)
        try:
            dlq = KafkaDlq(self.cfg, max_bytes=4096)
            await dlq.producer.stop()
        finally:
            await transport.stop()

    async def test_late_network_response_after_reassignment(self):
        await self.assign(self.a)
        sent, ack = asyncio.Event(), asyncio.Event()

        async def commit(offsets):
            sent.set()
            await ack.wait()
            raise errors.UnknownMemberIdError()

        self.client.commit.side_effect = commit
        self.client.getmany.return_value = self.message(self.a)
        await self.loop.step()
        await asyncio.wait_for(sent.wait(), 1)
        self.loop.lost({self.a})
        await self.assign(self.a)
        ack.set()
        await asyncio.sleep(0)
        self.assertEqual(self.loop.states[self.a].confirmed, 4)
        self.client.commit.assert_awaited_once()

    async def test_position_timeout_recovers_without_offset_reset(self):
        self.client.committed.side_effect = [TimeoutError(), 4]
        await self.assign(self.a)
        self.assertEqual(self.loop.states[self.a].phase, "VALIDATING")
        self.client.seek.assert_not_called()
        self.now += 2
        await self.loop.step()
        self.client.seek.assert_called_once_with(self.a, 4)
        self.assertEqual(self.loop.states[self.a].phase, "ASSIGNED")

    async def test_idle_wait_rotates_and_preserves_wire_bytes(self):
        await self.assign(self.a, self.b)
        self.client.getmany.side_effect = [{}, {}, self.message(self.b), self.message(self.a)]
        await self.loop.step(100)
        await asyncio.sleep(0)
        record = self.ingress.handle.await_args.args[0]
        self.assertEqual((record.partition, record.key, record.value), (1, b"k", b"v"))
        await self.loop.step(100)
        await asyncio.sleep(0)
        calls = self.client.getmany.await_args_list
        self.assertEqual([c.args for c in calls], [(self.a,), (self.b,), (self.a, self.b), (self.a,)])
        self.assertTrue(all(c.kwargs["max_records"] == 1 for c in calls))
