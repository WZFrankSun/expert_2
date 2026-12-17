import asyncio
import base64
import json
import threading
import unittest
from dataclasses import replace
from unittest.mock import AsyncMock, Mock

from mq.contract import InvalidMessage, Record, Source, event_id
from mq.events import EventStore, NoticeConflict, NoticeFailure, NoticeUnknown
from mq.ingress import Dlq, isolate


class IsolationTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        self.record = Record(Source("dev", "epoch-1", "prices"), 1, 42, b"private-key", b"private-value\xff",
                             timestamp_ms=1700000000123)
        self.error = InvalidMessage("INVALID_KEY", "request-1")
        self.send = AsyncMock()
        self.dlq = Dlq(self.send, max_bytes=4096)
        self.enqueue = Mock(return_value="STORED")
        self.events = EventStore(self.enqueue, event_factory=dict)

    async def test_ack_before_persist_and_duplicate(self):
        trace = []
        saved = {}

        async def send(key, payload):
            trace.append("ack")

        def enqueue(notice):
            trace.append("save")
            if notice["event_id"] in saved:
                self.assertEqual(saved[notice["event_id"]], notice)
                return "DUPLICATE_DB"
            saved[notice["event_id"]] = notice
            return "STORED"

        self.send.side_effect = send
        self.enqueue.side_effect = enqueue
        with self.assertLogs("mq.ingress", level="INFO") as logs:
            for _ in range(2):
                await isolate(self.record, self.error, self.dlq, self.events)
                trace.append("eligible")
        self.assertEqual(trace, ["ack", "save", "eligible"] * 2)
        self.assertEqual(list(saved), [event_id(self.record)])
        notice = saved[event_id(self.record)]
        self.assertEqual(notice["source_id"], "dev")
        self.assertEqual(notice["occurred_at"], 1700000000.123)
        payload = json.loads(notice["payload"])
        self.assertEqual(payload["failed_at"], "2023-11-14T22:13:20.123000+00:00")
        self.assertEqual(payload["failed_at"], json.loads(self.send.await_args.args[1])["failed_at"])
        self.assertEqual(notice["request_id"], "request-1")
        self.assertEqual(notice["error_code"], "INVALID_KEY")
        self.assertNotIn("private", str(notice) + str(logs.output))
        self.assertNotIn("request-1", str(logs.output))

    async def test_dlq_bytes_roundtrip_and_missing_identity(self):
        for key, value in ((None, b""), (b"", None), (b"\x00", b"\xff")):
            record = replace(self.record, key=key, value=value)
            with self.assertLogs("mq.ingress", level="ERROR"):
                await isolate(record, InvalidMessage("INVALID_JSON", None), self.dlq, self.events)
            sent_key, raw = self.send.await_args.args
            body = json.loads(raw)
            self.assertEqual(sent_key, event_id(record).encode())
            self.assertEqual(body["event_id"], event_id(record))
            self.assertEqual(body["original_offset"], 42)
            self.assertEqual(body["original_partition"], 1)
            self.assertEqual(body["original_topic"], "prices")
            for name, expected in (("original_key", key), ("original_value", value)):
                actual = body[name]
                self.assertEqual(None if actual is None else base64.b64decode(actual), expected)
        self.enqueue.assert_not_called()

    async def test_ack_failure_and_size_limit_stop_before_enqueue(self):
        self.send.side_effect = TimeoutError
        with self.assertRaises(TimeoutError):
            await isolate(self.record, self.error, self.dlq, self.events)
        with self.assertRaises(OverflowError):
            await isolate(self.record, self.error, Dlq(self.send, max_bytes=12), self.events)
        self.send.assert_awaited_once()
        self.enqueue.assert_not_called()

    async def test_receipts_fail_closed(self):
        for reply, exc in (("CONFLICT", NoticeConflict), ("FAILED", NoticeFailure),
                           ("INCOMPLETE", NoticeFailure), ("UNAVAILABLE", NoticeFailure),
                           ("UNKNOWN", NoticeUnknown), (None, NoticeUnknown),
                           ("COMMITTED", NoticeUnknown), (True, NoticeUnknown)):
            with self.subTest(reply=reply):
                self.enqueue.return_value = reply
                with self.assertRaises(exc):
                    await isolate(self.record, self.error, self.dlq, self.events)
        self.enqueue.side_effect = OSError
        with self.assertRaises(NoticeFailure):
            await isolate(self.record, self.error, self.dlq, self.events)

    async def test_unavailable_original_time_blocks_notice(self):
        with self.assertRaises(NoticeUnknown):
            await isolate(replace(self.record, timestamp_ms=None), self.error, self.dlq, self.events)
        self.enqueue.assert_not_called()

    def test_only_verified_duplicates_return_false(self):
        for result in ("STORED", "SPOOLED", "DUPLICATE_DB", "DUPLICATE_SPOOL"):
            self.enqueue.return_value = result
            self.assertIs(self.events.save_isolated(self.record, self.error, 100),
                          result in ("STORED", "SPOOLED"))

    async def test_wait_for_durable_spool_without_blocking_loop(self):
        loop = asyncio.get_running_loop()
        started = asyncio.Event()
        release = threading.Event()

        def enqueue(notice):
            loop.call_soon_threadsafe(started.set)
            if not release.wait(3):
                raise TimeoutError
            return "SPOOLED"

        self.enqueue.side_effect = enqueue
        pending = asyncio.create_task(isolate(self.record, self.error, self.dlq, self.events))
        try:
            await asyncio.wait_for(started.wait(), 2)
            self.assertFalse(pending.done())
        finally:
            release.set()
        await pending
