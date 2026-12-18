import sqlite3
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Event
from unittest.mock import Mock, patch

import anyio
import requests

from integrations.result_http import DeliveryAttempt
from pricing.notice_store import NoticeStore
from test_notice_store import event


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.now = 0
        self.store = NoticeStore(Path(tmp.name) / "test.db", clock=lambda: self.now)
        self.store.insert(event())
        self.client = Mock()

    def worker(self):
        from pricing.notice_delivery import NoticeWorker
        return NoticeWorker(self.store, "test", self.client, concurrency=1)

    def test_retry_restart_and_lease(self):
        self.client.send.return_value = DeliveryAttempt(False, True)
        starts = []
        for self.now in range(25):
            if self.worker().run_once(self.now):
                starts.append(self.now)
        self.assertEqual(starts, [0, 2, 7, 17])
        self.assertEqual([c.args[0] for c in self.client.send.call_args_list], [event().payload] * 4)
        self.assertEqual(self.store.backlog("test"), {"FAILED": 1})

    def test_ack_write_failure_retries_local_save_only(self):
        worker = self.worker()
        self.client.send.return_value = DeliveryAttempt(True, False)
        with patch.object(self.store, "finish", side_effect=sqlite3.OperationalError):
            self.assertFalse(worker.run_once(0))
        self.assertTrue(worker.run_once(100))
        self.assertEqual(self.client.send.call_count, 1)
        self.assertFalse(self.worker().run_once(101))
        self.assertEqual(self.store.backlog("test"), {})

    def test_expired_lease(self):
        self.assertTrue(hasattr(self.store, "claim_due"))
        with ThreadPoolExecutor(2) as pool:
            leases = list(pool.map(lambda _: self.store.claim_due("test", 0), range(2)))
        self.assertEqual(leases.count(None), 1)
        old = next(filter(bool, leases))
        new = self.store.claim_due("test", 100)
        self.assertEqual(new.attempt, 2)
        self.assertFalse(self.store.finish(old, 101, None, None))
        self.assertTrue(self.store.finish(new, 101, None, None))
        self.assertFalse(self.worker().run_once(500))

    def test_slow_send_does_not_block_loop_or_lose_ownership(self):
        started, stop = Event(), Event()

        def slow(payload):
            started.set()
            stop.wait(5)
            return DeliveryAttempt(True, False)

        self.client.send.side_effect = slow
        worker = self.worker()

        async def run():
            async with anyio.create_task_group() as group:
                group.start_soon(worker.run)
                try:
                    with anyio.fail_after(2):
                        while not started.is_set():
                            await anyio.sleep(0.01)
                    self.assertIsNone(self.store.claim_due("test", 100))
                    self.store.insert(replace(event(), event_id="other"))
                    await anyio.sleep(0.1)
                    self.assertEqual(self.client.send.call_count, 1)
                finally:
                    stop.set()
                    group.cancel_scope.cancel()

        anyio.run(run)
        self.assertEqual(self.store.backlog("test"), {"PENDING": 1})

    def test_http_and_retry_after(self):
        from integrations.exception_http import ExceptionHttpClient
        from integrations.retry_after import retry_after
        self.assertEqual(retry_after("Thu, 01 Jan 1970 00:01:00 GMT", 0), 60)
        self.assertEqual(retry_after("8", 2), 10)
        self.assertIsNone(retry_after("-1", 2))
        http = ExceptionHttpClient("https://example.invalid", token="dummy",
                                   acknowledge=lambda body: body == b"ok", clock=lambda: 0)
        with patch("requests.Session.post") as post:
            response = post.return_value.__enter__.return_value
            response.headers = {"Retry-After": "9"}
            for code in (400, 401, 403, 302, 408, 429, 503):
                response.status_code = code
                result = http.send(b"original")
                self.assertEqual(result.retryable, code in (408, 429, 503))
                self.assertFalse(result.delivered)
                if code == 429:
                    self.assertEqual(result.retry_at, 9)
            self.assertFalse(post.call_args.kwargs["allow_redirects"])
            self.assertEqual(post.call_args.kwargs["data"], b"original")
            response.status_code = 200
            response.iter_content.return_value = [b"unknown"]
            self.assertFalse(http.send(b"x").delivered)
            response.iter_content.return_value = [b"ok"]
            self.assertTrue(http.send(b"x").delivered)
            post.side_effect = requests.Timeout
            self.assertTrue(http.send(b"x").retryable)

    def test_rate_limit_and_permanent(self):
        self.client.send.side_effect = [DeliveryAttempt(False, True, 429, retry_at=9),
                                        DeliveryAttempt(False, False, 403)]
        self.worker().run_once(0)
        self.assertFalse(self.worker().run_once(8))
        self.now = 9
        self.assertTrue(self.worker().run_once(9))
        self.assertFalse(self.worker().run_once(100))
        self.assertEqual(self.store.backlog("test"), {"FAILED": 1})
