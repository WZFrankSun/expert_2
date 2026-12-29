import json
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from unittest.mock import patch
from time import monotonic

from integrations.sp_http import SpHttpClient, UpstreamError, _verification_tls
from pricing.db.errors import PoolTimeout
from pricing.dispatch import Dispatcher
from pricing.workflow import WorkflowPolicy
from test_workflow import WorkflowCase, quote


class BacklogTests(WorkflowCase):
    """停机或故障后同时到期的任务很多时，按生产限速（读价每秒 5 次）每条都要先读一次价再下结论。"""
    count = 60

    def setUp(self):
        super().setUp()
        self.boot(WorkflowPolicy(get_rps=1000, post_rps=1000))
        for index in range(self.count):
            self.workflow.enqueue(replace(self.task, request_id=f"r{index:03}", seller_sku=f"SKU-{index:03}",
                                          approval_id=f"a{index}"))
        while self.upstream.modify_price.call_count < self.count:
            self.tick()
        self.tick()

    def boot(self, policy):
        self.policy = policy
        self.restart()
        self.dispatcher = Dispatcher(self.workflow)
        self.dispatcher.limits.clock = lambda: self.now
        self.addCleanup(self.dispatcher.close)

    def tick(self, seconds=0.2):
        self.dispatcher.tick(self.now)
        self.dispatcher.drain()
        self.now += seconds

    def finish(self, seconds):
        """推进到全部有结论，最多 seconds 秒；返回各结论的数量。"""
        end = self.now + seconds
        while True:
            rows = self.direct("SELECT outcome FROM pricing_tasks")
            codes = Counter((json.loads(row[0]) or {}).get("code") for row in rows)
            if None not in codes or self.now >= end:
                return codes
            self.tick()

    def test_every_overdue_task_is_read_after_downtime(self):
        self.now += 3600
        self.upstream.get_item.return_value = quote("42.99")
        self.boot(WorkflowPolicy())
        self.assertEqual(self.finish(30), {"PRICE_UPDATE_CONFIRMED": self.count})

    def test_every_overdue_task_is_read_after_storage_recovery(self):
        self.boot(WorkflowPolicy())
        self.now += 3
        with patch.object(self.workflow, "_verify", side_effect=PoolTimeout("busy")):
            while self.direct("SELECT count(*) FROM pricing_tasks WHERE next_attempt_at IS NOT NULL")[0][0]:
                self.tick(1)
        self.direct("UPDATE pricing_tasks SET verification_deadline=%s", (self.now,))
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.finish(61), {"PRICE_UPDATE_CONFIRMED": self.count})


class WindowTests(WorkflowCase):
    def setUp(self):
        super().setUp()
        self.policy = WorkflowPolicy()
        self.now = 0
        self.restart()
        self.workflow.enqueue(self.task)
        self.run_step()

    def test_polls_early_then_every_minute_then_once_before_deadline(self):
        starts = []

        def observe(*args, **kwargs):
            starts.append(self.now)
            self.now += 1  # 读价耗时不推迟后续节点
            return quote("49.99")

        self.upstream.get_item.side_effect = observe
        while (state := self.workflow.get(self.task.request_id)).outcome is None:
            self.now = state.next_attempt_at
            self.assertTrue(self.workflow.run_once())
        self.assertEqual(starts, [5, 10, 20, 30, 40, *range(100, 881, 60), 890])
        self.assertEqual((self.now, state.outcome["code"]), (900, "PRICE_VERIFICATION_TIMEOUT"))
        self.upstream.modify_price.assert_called_once()

    def test_read_errors_never_end_the_task(self):
        errors = [UpstreamError("x", http_status=200, server_code=20001),
                  UpstreamError("x", http_status=404), UpstreamError("x", http_status=503)]
        for due, error in zip((5, 10, 20), errors):
            self.now, self.upstream.get_item.side_effect = due, error
            self.assertIsNone(self.run_step().outcome)
        self.now, self.upstream.get_item.side_effect = 30, None
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step().outcome["status"], "CONFIRMED")

    def test_overdue_after_downtime_reads_once_before_concluding(self):
        self.now = 5000
        self.restart()
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step().outcome["status"], "CONFIRMED")

    def test_overdue_after_downtime_still_concludes_when_unchanged(self):
        self.now = 5000
        self.restart()
        self.assertIsNone(self.run_step().outcome)
        self.assertEqual(self.run_step(10).outcome["code"], "PRICE_VERIFICATION_TIMEOUT")
        self.assertEqual(self.upstream.get_item.call_count, 2)

    def test_tasks_from_an_older_shorter_window_get_the_full_window(self):
        """升级前按 60 秒窗口保存的任务，重启后按受理时间加 15 分钟计算，不提前释放商品。"""
        self.direct("UPDATE pricing_tasks SET verification_deadline=60")
        self.now = 120
        self.restart()
        self.assertIsNone(self.run_step().outcome)
        self.assertEqual(self.workflow.get(self.task.request_id).verification_deadline, 900)

    def test_missed_minute_nodes_are_not_replayed_in_a_burst(self):
        for due in (5, 10, 20, 30, 40):
            self.now = due
            self.run_step()
        self.now = 420
        self.assertEqual(self.run_step().next_attempt_at, 460)

    def test_slow_first_and_restart(self):
        def slow(*args, **kwargs):
            self.now = 13
            return quote("49.99")

        self.upstream.get_item.side_effect = slow
        self.run_step(5)
        self.restart()
        self.upstream.get_item.side_effect = None
        self.assertEqual(self.run_step().next_attempt_at, 20)
        self.upstream.get_item.return_value = quote("42.99")
        self.assertEqual(self.run_step(7).outcome["status"], "CONFIRMED")
        self.assertEqual(self.upstream.get_item.call_count, 4)

    def test_deadline_during_io(self):
        release = Event()
        done = Event()

        def slow(*args, **kwargs):
            release.wait(3)
            done.set()
            return quote("42.99")

        self.upstream.get_item.side_effect = slow
        start = monotonic()
        try:
            state = self.run_step(899.8)
            self.assertLess(monotonic() - start, 1.5)
            self.assertEqual(state.outcome["status"], "UNKNOWN")
            self.assertLessEqual(self.upstream.get_item.call_args.kwargs["timeout"], 0.201)
            self.assertEqual(self.manual()["code"], "VERIFICATION_BUSY")
        finally:
            release.set()
        self.assertTrue(done.wait(2))
        self.assertEqual(self.workflow.get(self.task.request_id).outcome, state.outcome)
        self.assertEqual(self.pricing.store.get(self.access.client_id, self.task.request_id).status, "SUBMITTED")

    def manual(self):
        return self.pricing.get_price(self.access, shop=self.task.shop, seller_sku=self.task.seller_sku,
                                      marketplace=self.task.marketplace, request_id=self.task.request_id)

    def test_manual_read_blocks_auto_without_consuming_attempt(self):
        started, release = Event(), Event()

        def slow(*args, **kwargs):
            started.set()
            release.wait(3)
            return quote("42.99")

        self.upstream.get_item.side_effect = slow
        with ThreadPoolExecutor(1) as pool:
            future = pool.submit(self.manual)
            try:
                self.assertTrue(started.wait(2))
                self.assertEqual(self.run_step(5).verification_attempts, 0)
            finally:
                release.set()
            future.result()
        self.assertEqual(self.run_step(1).outcome["status"], "CONFIRMED")
        self.assertEqual(self.upstream.get_item.call_count, 2)

    def test_late_answer_discarded(self):
        def late(*args, **kwargs):
            self.now = 900
            return quote("42.99")

        self.upstream.get_item.side_effect = late
        self.assertEqual(self.run_step(5).outcome["status"], "UNKNOWN")
        self.assertEqual(self.pricing.store.get(self.access.client_id, self.task.request_id).status, "SUBMITTED")

    def test_no_read_at_deadline(self):
        state = self.run_step(900)
        self.assertEqual(state.outcome["status"], "UNKNOWN")
        self.assertEqual(state.verification_attempts, 0)
        self.upstream.get_item.assert_called_once()

    def test_interrupted_first_read_does_not_start_second_early(self):
        self.upstream.get_item.side_effect = SystemExit
        with self.assertRaises(SystemExit):
            self.run_step(5)
        self.restart()
        self.upstream.get_item.side_effect = None
        self.workflow.run_once()
        self.assertEqual(self.upstream.get_item.call_count, 2)
        self.assertEqual(self.workflow.get(self.task.request_id).next_attempt_at, 10)
        self.assertEqual(self.run_step(5).verification_attempts, 2)

    def test_expiry_waiting_for_reservation(self):
        reserve = self.workflow.store.begin_verify

        def delayed(lease, now):
            self.now = 900
            return reserve(lease, now)

        with patch.object(self.workflow.store, "begin_verify", delayed):
            state = self.run_step(5)
        self.assertEqual(state.outcome["status"], "UNKNOWN")
        self.assertEqual(state.verification_attempts, 0)
        self.upstream.get_item.assert_called_once()

    def test_slow_stream_has_one_total_budget(self):
        started = Event()
        stop = Event()

        class Slow(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def do_GET(self):
                self.send_response(200)
                self.send_header("Content-Length", "100")
                self.end_headers()
                started.set()
                try:
                    for _ in range(100):
                        self.wfile.write(b" ")
                        if stop.wait(0.05):
                            break
                except OSError:
                    pass

        with ThreadingHTTPServer(("127.0.0.1", 0), Slow) as server:
            thread = Thread(target=server.serve_forever)
            thread.start()
            try:
                http = SpHttpClient(f"http://127.0.0.1:{server.server_port}", "offline")
                target = self.task.normalized()[1]
                _verification_tls()
                start = monotonic()
                with self.assertRaises(UpstreamError):
                    http.get_item(target, timeout=1.5)
                self.assertTrue(started.is_set())
                self.assertLess(monotonic() - start, 3)
            finally:
                stop.set()
                server.shutdown()
                thread.join()
