"""T5: P3 mapping onto the shared P1 notice ingress.

Stub-only. The double below mirrors the P1 contract read from 6e4729f
(pricing/notices.py: NoticeIngress.save(NoticeEvent) -> SaveReceipt). It is
not a P1 implementation: no storage, spool, sender, retry or resend. Joint
acceptance against the confirmed P1 baseline has NOT run.
"""
import asyncio
import json
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field, fields
from enum import StrEnum
from importlib.util import find_spec
from unittest.mock import AsyncMock, Mock

from mq.contract import Record, Source, event_id
from mq.events import EventStore, NoticeConflict, NoticeFailure, NoticeUnknown
from mq.ingress import Dlq, Ingress

JOINT_NOT_RUN = "joint acceptance not run: requires confirmed P1 notice baseline"


class StubReceipt(StrEnum):
    STORED = "STORED"
    DUPLICATE_DB = "DUPLICATE_DB"
    UNAVAILABLE = "UNAVAILABLE"
    UNKNOWN = "UNKNOWN"
    CONFLICT = "CONFLICT"
    SPOOLED = "SPOOLED"
    DUPLICATE_SPOOL = "DUPLICATE_SPOOL"
    FAILED = "FAILED"
    INCOMPLETE = "INCOMPLETE"


@dataclass(frozen=True)
class StubEvent:
    event_id: str
    source: str
    source_id: str
    event_type: str
    request_id: str | None
    occurred_at: float
    error_code: str
    error_message: str
    payload: bytes = field(repr=False)


EXPECTED = {
    StubReceipt.STORED: True,
    StubReceipt.SPOOLED: True,
    StubReceipt.DUPLICATE_DB: False,
    StubReceipt.DUPLICATE_SPOOL: False,
    StubReceipt.CONFLICT: NoticeConflict,
    StubReceipt.FAILED: NoticeFailure,
    StubReceipt.UNAVAILABLE: NoticeFailure,
    StubReceipt.INCOMPLETE: NoticeFailure,
    StubReceipt.UNKNOWN: NoticeUnknown,
}

SOURCE = Source("dev", "epoch-1", "prices")


def bad_record(offset=7, request_id="req-1"):
    # Valid JSON with a reliable request_id but no matching key: INVALID_KEY.
    value = json.dumps({"request_id": request_id}).encode()
    return Record(SOURCE, 0, offset, None, value, timestamp_ms=1700000000000)


class StubIngress:
    """Only the single P1 entry point P3 may call."""

    def __init__(self, receipts):
        self.receipts = list(receipts)
        self.events = []

    def save(self, event):
        self.events.append(event)
        return self.receipts.pop(0)


class NoticeMappingTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.pool = ThreadPoolExecutor(max_workers=2)
        self.addCleanup(self.pool.shutdown)
        self.send = AsyncMock()
        self.workflow = Mock(spec=["enqueue"])

    def ingress(self, notices):
        events = EventStore(notices.save, event_factory=StubEvent, executor=self.pool)
        return Ingress(self.workflow, Dlq(self.send, max_bytes=65536), events, executor=self.pool)

    def test_every_p1_receipt_has_a_mapping(self):
        self.assertEqual(set(EXPECTED), set(StubReceipt))

    async def test_receipts_map_to_commit_eligibility(self):
        for receipt, expected in EXPECTED.items():
            with self.subTest(receipt=receipt):
                notices = StubIngress([receipt])
                handle = self.ingress(notices).handle(bad_record())
                if isinstance(expected, bool):
                    self.assertEqual(await handle, "ISOLATED")
                else:
                    with self.assertRaises(expected):
                        await handle
                self.assertEqual(len(notices.events), 1)
        self.workflow.enqueue.assert_not_called()

    async def test_event_matches_p1_fields_and_replay_is_byte_identical(self):
        notices = StubIngress([StubReceipt.STORED, StubReceipt.DUPLICATE_DB])
        ingress = self.ingress(notices)
        for _ in range(2):
            self.assertEqual(await ingress.handle(bad_record()), "ISOLATED")
        first, again = notices.events
        self.assertEqual(first, again)
        self.assertEqual(first.payload, again.payload)
        self.assertEqual((first.source, first.source_id, first.event_type), ("P3", "dev", "KAFKA_MESSAGE_ERROR"))
        self.assertEqual(first.event_id, event_id(bad_record()))
        self.assertEqual(first.occurred_at, 1700000000.0)
        payload = json.loads(first.payload)
        self.assertEqual(set(payload), {"event_id", "request_id", "error_code", "error_message", "failed_at"})
        self.assertEqual((payload["event_id"], payload["request_id"]), (first.event_id, "req-1"))
        self.assertEqual(self.send.await_count, 2)

    async def test_unidentified_message_never_reaches_p1(self):
        notices = Mock(spec=["save"])
        record = Record(SOURCE, 0, 8, None, b"\xff", timestamp_ms=1700000000000)
        with self.assertLogs("mq.ingress", level="ERROR"):
            self.assertEqual(await self.ingress(notices).handle(record), "ISOLATED")
        notices.save.assert_not_called()
        self.send.assert_awaited_once()

    async def test_dlq_failure_stops_before_p1(self):
        notices = Mock(spec=["save"])
        self.send.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            await self.ingress(notices).handle(bad_record())
        notices.save.assert_not_called()

    async def test_slow_p1_save_does_not_block_event_loop(self):
        started, release = asyncio.Event(), asyncio.Event()
        loop = asyncio.get_running_loop()

        def save(event):
            loop.call_soon_threadsafe(started.set)
            asyncio.run_coroutine_threadsafe(release.wait(), loop).result(3)
            return StubReceipt.SPOOLED

        notices = Mock(spec=["save"])
        notices.save.side_effect = save
        pending = asyncio.create_task(self.ingress(notices).handle(bad_record()))
        await asyncio.wait_for(started.wait(), 2)
        ticks = 0
        for _ in range(3):
            await asyncio.sleep(0)
            ticks += 1
        self.assertFalse(pending.done())
        release.set()
        self.assertEqual(await pending, "ISOLATED")
        self.assertEqual(ticks, 3)


@unittest.skipUnless(find_spec("pricing.notices"), JOINT_NOT_RUN)
class StubFidelityTests(unittest.TestCase):
    def test_stub_matches_p1_contract(self):
        from pricing.notices import NoticeEvent, SaveReceipt

        self.assertEqual({r.value for r in SaveReceipt}, {r.value for r in StubReceipt})
        self.assertEqual([f.name for f in fields(NoticeEvent)], [f.name for f in fields(StubEvent)])
        self.assertEqual({r.value for r in SaveReceipt if r.reliable},
                         {r.value for r, v in EXPECTED.items() if isinstance(v, bool)})


class JointAcceptanceTests(unittest.TestCase):
    @unittest.skip(JOINT_NOT_RUN)
    def test_retry_restart_and_resend(self):
        self.fail("Write against the confirmed P1 baseline: send_times [0, 2, 7, 17], resend keeps event_id.")


if __name__ == "__main__":
    unittest.main()
