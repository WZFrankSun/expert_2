import asyncio
import unittest
from collections import defaultdict, deque
from unittest.mock import AsyncMock

from mq.consumer import ConsumerLoop
from mq.contract import Record, Source
from mq.partitions import DatabaseUnavailable, FairPoll, LostOwnership, ManualIntervention


A, B, C = [("prices", i) for i in range(3)]


class FakeBroker(FairPoll):
    def __init__(self):
        super().__init__()
        self.records = defaultdict(deque)
        self.commits = []
        self.saved = defaultdict(int)
        self.errors = deque()
        self.probes = []

    def queue(self, tp, *offsets):
        for offset in offsets:
            self.records[tp].append(Record(Source("dev", "one", tp[0]), tp[1], offset, None, None))

    async def fetch(self, parts, timeout_ms):
        self.probes.append(parts)
        for tp in parts:
            if self.records[tp]:
                return self.records[tp].popleft()
        return None

    async def commit(self, tp, next_offset, epoch):
        self.commits.append((tp, next_offset, epoch))
        if self.errors:
            raise self.errors.popleft()
        self.saved[tp] = next_offset

    async def positions(self, tp):
        return self.saved[tp], 0, 1000


class PartitionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.now = 0
        self.broker = FakeBroker()
        self.ingress = AsyncMock()
        self.ingress.handle.return_value = "ENQUEUED"
        self.probe = AsyncMock(return_value=True)
        self.loop = ConsumerLoop(self.broker, self.ingress, clock=lambda: self.now,
                                 probe=self.probe, drain_timeout=0.05)
        await self.loop.assigned({A, B, C})

    async def tick(self, count=1):
        for _ in range(count):
            await self.loop.step()
            for _ in range(3):
                await asyncio.sleep(0)

    async def test_hot_partition_fairness(self):
        self.broker.queue(A, *range(20))
        self.broker.queue(B, 3)
        self.broker.queue(C, 7)
        await self.tick(3)
        self.assertEqual([tp for tp, _, _ in self.broker.commits], [A, B, C])
        self.assertEqual(self.broker.probes, [(A,), (B,), (C,)])

    async def test_revoke_while_write_pending(self):
        release = asyncio.Event()
        async def slow(record):
            if record.partition == 0:
                await release.wait()
            return "ISOLATED"
        self.ingress.handle.side_effect = slow
        self.broker.queue(A, 4)
        self.broker.queue(B, 9)
        await self.tick(2)
        self.assertEqual(dict(self.broker.saved), {B: 10})
        await asyncio.wait_for(self.loop.revoked({A}), 1)
        await self.loop.assigned({A})
        self.broker.queue(A, 4)
        await self.tick()
        self.assertEqual(self.ingress.handle.await_count, 2)
        release.set()
        await asyncio.sleep(0)
        self.assertEqual(len(self.broker.commits), 1)
        await self.tick(2)
        self.assertEqual(self.broker.saved[A], 5)
        self.assertEqual(self.ingress.handle.await_count, 3)

    async def test_drain_commits_completed_record_only(self):
        release = asyncio.Event()
        async def slow(record):
            await release.wait()
            return "DUPLICATE"
        self.ingress.handle.side_effect = slow
        self.broker.queue(A, 41, 45)
        await self.tick(2)
        self.assertEqual(self.ingress.handle.await_count, 1)
        asyncio.get_running_loop().call_soon(release.set)
        await self.loop.revoked({A})
        self.assertEqual(self.broker.saved[A], 42)
        await self.tick()
        self.assertEqual(self.ingress.handle.await_count, 1)

    async def test_failure_does_not_skip_or_reorder(self):
        self.ingress.handle.side_effect = [TimeoutError()] * 5 + ["ENQUEUED", "DUPLICATE"]
        self.broker.queue(A, 41, 45)
        with self.assertLogs("mq.consumer", level="INFO") as logs:
            for delay in (2, 5, 10, 30, 30):
                await self.tick()
                self.assertFalse(self.broker.commits)
                self.assertEqual(self.loop.states[A].retry_at, self.now + delay)
                self.now += delay
            await self.tick(2)
        self.assertEqual([n for _, n, _ in self.broker.commits], [42, 46])
        self.assertEqual(sum(r.levelname == "CRITICAL" for r in logs.records), 1)
        self.assertIn("recovered", str(logs.output))

    async def test_commit_timeout_reconciles_without_reprocessing(self):
        for tp, position in ((A, 0), (B, 6), (C, 9)):
            self.broker.queue(tp, 5)
            self.broker.errors.append(TimeoutError())
            await self.tick()
            self.broker.saved[tp] = position
            self.now += 2
            await self.tick()
        self.assertEqual([tp for tp, _, _ in self.broker.commits], [A, A, B, C])
        self.assertEqual(self.ingress.handle.await_count, 3)
        self.assertEqual(self.loop.states[C].phase, "MANUAL")

    async def test_lost_and_manual_never_retry(self):
        self.broker.errors.extend([LostOwnership(), ManualIntervention()])
        self.broker.queue(A, 1)
        self.broker.queue(B, 2)
        await self.tick(2)
        self.now += 100
        await self.tick(2)
        self.assertEqual(len(self.broker.commits), 2)
        self.assertNotIn(A, self.loop.states)
        self.assertEqual(self.loop.states[B].phase, "MANUAL")

    async def test_database_pause_and_probe(self):
        self.ingress.handle.side_effect = [DatabaseUnavailable(), "ENQUEUED", "DUPLICATE"]
        self.broker.queue(A, 1)
        self.broker.queue(B, 2)
        await self.tick(2)
        self.assertEqual(self.ingress.handle.await_count, 1)
        self.now += 2
        await self.tick(4)
        self.probe.assert_awaited_once()
        self.assertEqual(dict(self.broker.saved), {A: 2, B: 3})

    async def test_slow_dlq_and_background_heartbeat(self):
        release = asyncio.Event()
        active = defaultdict(int)
        peak = defaultdict(int)
        total_peak = 0

        async def isolate(record):
            nonlocal total_peak
            part = record.partition
            active[part] += 1
            peak[part] = max(peak[part], active[part])
            total_peak = max(total_peak, sum(active.values()))
            if part == 0:
                await release.wait()
            active[part] -= 1
            return "ISOLATED"

        self.ingress.handle.side_effect = isolate
        self.broker.queue(A, 1, 2)
        self.broker.queue(B, 8)
        self.broker.queue(C, 4)
        await self.tick(4)
        self.assertEqual(dict(self.broker.saved), {B: 9, C: 5})
        self.assertEqual(peak, {0: 1, 1: 1, 2: 1})
        self.assertGreaterEqual(total_peak, 2)
        beats = []

        async def heartbeat():
            while A in self.loop.states:
                await asyncio.sleep(0.001)
                beats.append(1)

        background = asyncio.create_task(heartbeat())
        await self.loop.revoked({A})
        self.assertTrue(beats)
        release.set()
        await background
        await asyncio.sleep(0)
        self.assertNotIn(A, self.broker.saved)

    async def test_late_commit_ack_cannot_update_new_epoch(self):
        release = asyncio.Event()

        async def delayed(tp, offset, epoch):
            await release.wait()

        self.broker.commit = AsyncMock(side_effect=delayed)
        self.broker.queue(A, 12)
        await self.tick()
        previous = self.loop.states[A].epoch
        self.loop.lost({A})
        await self.loop.assigned({A})
        self.assertFalse(self.loop.owns(A, previous))
        release.set()
        await self.tick(2)
        self.assertIsNone(self.loop.states[A].confirmed)
        self.broker.commit.assert_awaited_once_with(A, 13, previous)

    async def test_all_paused_until_database_probe_succeeds(self):
        self.ingress.handle.side_effect = [DatabaseUnavailable(), "ENQUEUED"]
        self.probe.side_effect = [False, True]
        self.broker.queue(A, 2)
        await self.tick()
        self.now = 2
        await self.tick(3)
        self.assertEqual(self.broker.probes, [(A,)])
        self.assertEqual(self.probe.await_count, 1)
        self.now = 7
        await self.tick(3)
        self.assertEqual(self.broker.saved[A], 3)

    async def test_missing_broker_position_requires_review(self):
        self.broker.queue(A, 5)
        self.broker.errors.append(TimeoutError())
        await self.tick()
        self.broker.saved[A] = None
        self.now = 2
        await self.tick(2)
        self.assertEqual(self.loop.states[A].phase, "MANUAL")
        self.assertEqual(len(self.broker.commits), 1)
