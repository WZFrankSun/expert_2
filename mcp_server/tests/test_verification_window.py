from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Event, Thread
from unittest.mock import patch
from time import monotonic

from integrations.sp_http import SpHttpClient, UpstreamError, _verification_tls
from pricing.workflow import WorkflowPolicy
from test_workflow import WorkflowCase, quote


class WindowTests(WorkflowCase):
    def setUp(self):
        super().setUp()
        self.policy = WorkflowPolicy()
        self.now = 0
        self.restart()
        self.workflow.enqueue(self.task)
        self.run_step()

    def test_absolute_nodes(self):
        starts = []

        def observe(*args, **kwargs):
            starts.append(self.now)
            self.now += 1
            return quote("49.99")

        self.upstream.get_item.side_effect = observe
        for due in (5, 10, 20):
            self.assertEqual(self.workflow.get(self.task.request_id).next_attempt_at, due)
            self.now = due
            state = self.run_step()
        self.assertEqual(starts, [5, 10, 20])
        self.assertEqual(state.outcome["status"], "UNKNOWN")
        self.assertEqual(state.verification_attempts, 3)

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
            state = self.run_step(59.8)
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
            self.now = 60
            return quote("42.99")

        self.upstream.get_item.side_effect = late
        self.assertEqual(self.run_step(5).outcome["status"], "UNKNOWN")
        self.assertEqual(self.pricing.store.get(self.access.client_id, self.task.request_id).status, "SUBMITTED")

    def test_no_read_at_deadline(self):
        state = self.run_step(60)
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
            self.now = 60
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
