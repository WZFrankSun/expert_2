"""Offline scheduler tests with real SQLite leases and mocked upstream IO."""

import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Event, Lock

from integrations.sp_http import UpstreamError
from mcp_server.settings import _policy
from pricing.dispatch import Dispatcher
from pricing.rate_limit import RateLimits
from test_workflow import WorkflowCase, quote, response


class DispatchTests(WorkflowCase):
    def start(self, **options):
        self.workflow._policy = replace(self.policy, **options)
        self.dispatch = Dispatcher(self.workflow)
        self.addCleanup(self.dispatch.close)
        return self.dispatch

    def step(self):
        count = self.dispatch.tick(self.now)
        self.dispatch.drain()
        return count

    def enqueue(self, i):
        task = replace(self.task, request_id=f"r{i:03}", approval_id=f"a{i}", seller_sku=f"s{i}")
        self.workflow.enqueue(task)
        return task

    def test_mixed_priority_and_rate(self):
        limits = RateLimits()
        for channel, cap in (("GET", 5), ("POST", 2), ("RESULT", 5)):
            self.assertTrue(all(limits.try_acquire(channel, 0.99) for _ in range(cap)))
            self.assertFalse(limits.try_acquire(channel, 1.01))
            self.assertTrue(limits.try_acquire(channel, 1.99))
        self.start(concurrency=1, get_rps=2)
        self.enqueue(0)
        self.step()
        self.step()
        self.enqueue(1)
        self.now += 2
        self.upstream.get_item.return_value = quote("42.99")
        self.step()
        self.assertEqual(self.workflow.get("r000").outcome["status"], "CONFIRMED")
        self.assertIsNone(self.workflow.get("r001").outcome)

    def test_concurrency_bounds(self):
        for size in (1, 5, 10, 20):
            with self.subTest(size=size):
                reached, release, lock = Event(), Event(), Lock()
                active = peak = 0

                def slow(*args):
                    nonlocal active, peak
                    with lock:
                        active += 1
                        peak = max(active, peak)
                        if active == size:
                            reached.set()
                    release.wait(5)
                    with lock:
                        active -= 1
                    return quote("42.99")

                self.upstream.get_item.side_effect = slow
                self.start(concurrency=size, get_rps=50)
                for i in range(size):
                    self.enqueue(size * 100 + i)
                try:
                    self.dispatch.tick(self.now)
                    self.assertTrue(reached.wait(4))
                    self.assertEqual(peak, size)
                finally:
                    release.set()
                    self.dispatch.close()
                self.restart()

    def test_no_post_quota_no_submitting(self):
        self.start(post_rps=1)
        self.workflow.enqueue(self.task)
        self.assertTrue(self.dispatch.limits.try_acquire("POST", time.monotonic()))
        self.step()
        self.assertEqual(self.step(), 0)
        self.assertEqual(self.pricing.store.get(self.access.client_id, self.task.request_id).status, "PRECHECK")
        self.upstream.modify_price.assert_not_called()
        from pricing.operations import TaskAdmin
        admin = TaskAdmin(self.pricing, self.access)
        self.assertEqual(admin.cancel([self.task.request_id], "ops", "stop")[0]["operation_result"], "CANCELLED")

    def test_pause_invalidates_ready_price(self):
        from pricing.control_store import ControlStore
        self.start(concurrency=1)
        self.workflow.enqueue(replace(self.task, expected_current_price="49.99"))
        self.step()
        controls = ControlStore(self.pool)
        controls.set_paused(True, "ops")
        controls.set_paused(False, "ops")
        self.upstream.get_item.return_value = quote("46.00")
        for _ in range(3):
            self.step()
        self.assertEqual(self.workflow.get(self.task.request_id).outcome["code"], "PRICE_CHANGED_SINCE_APPROVAL")
        self.upstream.modify_price.assert_not_called()

    def test_limits_config(self):
        self.assertEqual(_policy({}).concurrency, 10)
        for key in ("WORKFLOW_CONCURRENCY", "SP_GET_RPS", "SP_POST_RPS", "RESULT_RPS"):
            for value in ("0", "nan", "inf", "1.5", "-1"):
                with self.assertRaises(ValueError):
                    _policy({key: value})
        with self.assertRaises(ValueError):
            _policy({"WORKFLOW_CONCURRENCY": "21"})
        self.assertEqual([_policy({"SP_POST_RPS": value}).post_rps for value in ("1", "2")], [1, 2])
        with self.assertRaisesRegex(ValueError, "SP_POST_RPS 不得大于 2"):
            _policy({"SP_POST_RPS": "3"})

    def test_429_channels(self):
        self.start(concurrency=1)
        self.workflow.enqueue(self.task)
        self.upstream.get_item.side_effect = UpstreamError("quota", http_status=429, retry_at=111)
        self.step()
        self.assertEqual(self.workflow.get(self.task.request_id).next_attempt_at, 111)
        self.assertFalse(self.dispatch.limits.try_acquire("GET", time.monotonic()))
        self.assertTrue(self.dispatch.limits.try_acquire("POST", time.monotonic()))

    def test_post_429_is_unknown(self):
        self.start(concurrency=1)
        self.workflow.enqueue(self.task)
        self.upstream.modify_price.side_effect = UpstreamError("quota", http_status=429, retry_at=110)
        self.step()
        self.step()
        self.assertEqual(self.pricing.store.get(self.access.client_id, self.task.request_id).status, "UNKNOWN")
        self.assertFalse(self.dispatch.limits.try_acquire("POST", time.monotonic()))
        self.upstream.get_item.return_value = quote("42.99")
        self.now += 2
        self.step()
        self.assertEqual(self.workflow.get(self.task.request_id).outcome["status"], "CONFIRMED")
        self.upstream.modify_price.assert_called_once()

    def test_real_request_starts_and_manual_priority(self):
        starts = {"GET": [], "POST": [], "RESULT": []}
        reads = []

        def read(target, **kwargs):
            starts["GET"].append(time.monotonic())
            reads.append(target.seller_sku)
            return quote("42.99" if kwargs or target.seller_sku == "manual" else "49.99")

        def post(*args, **kwargs):
            starts["POST"].append(time.monotonic())
            return {"status": "ACCEPTED", "submissionId": "s1"}

        def deliver(*args, **kwargs):
            starts["RESULT"].append(time.monotonic())
            return response(204)

        self.upstream.get_item.side_effect = read
        self.upstream.modify_price.side_effect = post
        self.receiver.post.side_effect = deliver
        self.start(concurrency=5, get_rps=5, post_rps=2, result_rps=2, verification_delays=(0, 1))
        for i in range(7):
            self.enqueue(i)
        # Completed reads can make POST work eligible within the same tick.
        for _ in range(5):
            self.step()
            if len(reads) == 5:
                break
        self.assertEqual(len(reads), 5)
        with ThreadPoolExecutor(1) as pool:
            manual = pool.submit(self.pricing.get_price, self.access, shop=self.task.shop,
                                 seller_sku="manual", marketplace=self.task.marketplace)
            until = time.monotonic() + 10
            while len(starts["RESULT"]) < 7 and time.monotonic() < until:
                self.now += 0.02
                self.dispatch.tick(self.now)
                time.sleep(0.02)
            self.dispatch.drain()
            self.assertTrue(manual.result(timeout=3)["ok"])
        self.assertEqual(reads[5], "manual")
        self.assertEqual([len(x) for x in starts.values()], [15, 7, 7])
        for channel, cap in (("GET", 5), ("POST", 2), ("RESULT", 2)):
            times = sorted(starts[channel])
            for i in range(cap, len(times)):
                self.assertGreaterEqual(times[i] - times[i-cap], 1, (channel, times))

    def test_aged_queue_and_deadline(self):
        self.start()
        heads = {"VERIFY": (100, 160), "NEW": (50, None)}
        self.assertEqual(self.dispatch._order(heads, 100)[0], "VERIFY")
        self.dispatch.waiting.pop("VERIFY")
        self.assertEqual(self.dispatch._order(heads, 102)[0], "NEW")
        # 到期前的最后一查不能被积压的预查挤掉。
        heads["VERIFY"] = (100, 111)
        self.assertEqual(self.dispatch._order(heads, 102)[0], "VERIFY")

    def test_slow_callback_does_not_hold_pricing_slot(self):
        started, release = Event(), Event()

        def slow(*args, **kwargs):
            started.set()
            release.wait(5)
            return response(204)

        self.start(concurrency=1)
        self.upstream.get_item.return_value = quote("42.99")
        self.receiver.post.side_effect = slow
        self.enqueue(0)
        self.step()
        self.dispatch.tick(self.now)
        try:
            self.assertTrue(started.wait(2))
            self.enqueue(1)
            self.dispatch.tick(self.now)
            until = time.monotonic() + 2
            while self.workflow.get("r001").outcome is None and time.monotonic() < until:
                time.sleep(0.01)
            self.assertEqual(self.workflow.get("r001").outcome["status"], "NO_CHANGE")
        finally:
            release.set()
            self.dispatch.drain()

    def test_retry_after_transport_and_result(self):
        from unittest.mock import patch
        from integrations.sp_http import SpHttpClient
        client = SpHttpClient("https://example.invalid", "test")
        for value, expected in (("9", 109), ("Thu, 01 Jan 1970 00:01:50 GMT", 110), ("bad", None)):
            reply = response(429)
            reply.headers["Retry-After"] = value
            with patch("integrations.sp_http.time", return_value=self.now), self.assertRaises(UpstreamError) as error:
                client._unwrap(reply)
            self.assertEqual(error.exception.retry_at, expected)
        self.start(concurrency=1)
        self.upstream.get_item.return_value = quote("42.99")
        self.workflow.enqueue(self.task)
        self.step()
        reply = response(429)
        reply.headers["Retry-After"] = "9"
        self.receiver.post.return_value = reply
        with patch("integrations.result_http.time", return_value=self.now):
            self.step()
        self.assertEqual(self.workflow.get(self.task.request_id).next_attempt_at, 109)
        self.assertFalse(self.dispatch.limits.try_acquire("RESULT", time.monotonic()))
        self.assertTrue(self.dispatch.limits.try_acquire("GET", time.monotonic()))

    def test_restart_rechecks_pending_snapshot(self):
        self.start(concurrency=1)
        self.workflow.enqueue(replace(self.task, expected_current_price="49.99"))
        self.step()
        self.dispatch.close()
        self.restart()
        self.start(concurrency=1)
        self.upstream.get_item.return_value = quote("41.99")
        self.step()
        self.assertEqual(self.workflow.get(self.task.request_id).outcome["code"], "PRICE_CHANGED_SINCE_APPROVAL")
        self.upstream.modify_price.assert_not_called()

    def test_throttled_verify_does_not_extend_deadline_or_charge_waits(self):
        self.start(concurrency=1)
        self.workflow.enqueue(self.task)
        self.step()
        self.step()
        self.now += 2
        self.upstream.get_item.side_effect = UpstreamError("quota", http_status=429, retry_at=300)
        self.step()
        state = self.workflow.get(self.task.request_id)
        self.assertEqual((state.verification_attempts, state.next_attempt_at), (1, 160))
        self.now = 160
        self.step()
        self.assertEqual(self.workflow.get(self.task.request_id).outcome["status"], "UNKNOWN")
        self.assertEqual(self.upstream.get_item.call_count, 2)
