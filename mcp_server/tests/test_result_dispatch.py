"""Independent result delivery: saved payloads only, never another price write."""

import json
import pymysql
import threading
import time
from contextlib import closing
from dataclasses import replace
from threading import Event
from unittest.mock import patch

from pricing.dispatch import Dispatcher
from pricing.operations import TaskAdmin
from pricing.outcomes import to_callback
from pricing.result_delivery import ResultDispatcher
from pricing.db.tx import tx
from test_workflow import WorkflowCase, quote, response


_STATUSES = ("CONFIRMED", "NO_CHANGE", "REJECTED", "FAILED", "UNKNOWN")


class ResultDispatchTests(WorkflowCase):
    def start(self, **options):
        self.workflow._policy = replace(self.policy, result_rps=10, **options)
        self.dispatch = Dispatcher(self.workflow)
        self.addCleanup(self.dispatch.close)
        return self.dispatch.results

    def deliver(self, results):
        count = 0
        while results.run_once(self.now):
            count += 1
            results.drain()
        results.drain()
        return count

    def test_callback_status_mapping_keeps_other_fields(self):
        for status, expected in {"CONFIRMED": "SUCCESS", "NO_CHANGE": "SUCCESS", "REJECTED": "FAILED",
                                 "FAILED": "FAILED", "UNKNOWN": "FAILED", "CANCELLED": "FAILED"}.items():
            outcome = {"request_id": "r", "status": status, "code": "C", "message": "m", "actual_price": None}
            with self.subTest(status=status):
                self.assertEqual(to_callback(outcome), {**outcome, "status": expected})
                self.assertEqual(outcome["status"], status)

    def saved_outcome(self, task, status):
        outcome = {
            "request_id": task.request_id, "shop": task.shop, "seller_sku": task.seller_sku,
            "marketplace": task.marketplace, "old_price": "49.99", "target_price": task.new_price,
            "currency": "EUR", "actual_price": None, "actual_currency": None, "checked_at": None,
            "amazon_submission_id": None, "status": status, "code": f"DEMO_{status}", "message": status,
        }
        with tx(self.pool) as db:
            db.execute("""UPDATE pricing_tasks SET outcome=%s, delivery_status='PENDING', next_attempt_at=%s
                          WHERE request_id=%s""", (json.dumps(outcome, ensure_ascii=False), self.now, task.request_id))

    def test_cancelled_original_and_retry(self):
        tasks = [replace(self.task, request_id=f"r{i}", approval_id=f"a{i}", seller_sku=f"s{i}") for i in range(6)]
        for task in tasks:
            self.workflow.enqueue(task)
        for task, status in zip(tasks, _STATUSES):
            self.saved_outcome(task, status)
        admin = TaskAdmin(self.pricing, self.access, can_resend=True, clock=lambda: self.now)
        self.assertEqual(admin.cancel(["r5"], "ops", "withdraw")[0]["operation_result"], "CANCELLED")
        saved = {task.request_id: self.workflow.get(task.request_id).outcome for task in tasks}
        self.assertEqual([saved[t.request_id]["status"] for t in tasks], [*_STATUSES, "CANCELLED"])
        posts_before = self.upstream.modify_price.call_count
        sends = []

        def receive(*args, json, **kwargs):
            sends.append(json)
            if json["request_id"] == "r5" and len([s for s in sends if s["request_id"] == "r5"]) == 1:
                reply = response(429)
                reply.headers["Retry-After"] = "9"
                return reply
            return response(204)

        self.receiver.post.side_effect = receive
        with patch("integrations.result_http.time", return_value=self.now):
            self.assertEqual(self.deliver(self.start()), 6)
        throttled = self.workflow.get("r5")
        self.assertEqual((throttled.delivery_status, throttled.next_attempt_at), ("PENDING", 109))

        # Restart the delivery side. The original body waits for Retry-After, then is resent unchanged.
        self.dispatch.close()
        self.restart()
        self.now = 108
        self.assertEqual(self.deliver(self.start()), 0)
        self.now = 109
        self.assertEqual(self.deliver(self.dispatch.results), 1)

        reported = {rid: {**outcome, "status": "SUCCESS" if outcome["status"] in ("CONFIRMED", "NO_CHANGE") else "FAILED"}
                    for rid, outcome in saved.items()}
        self.assertTrue(all(body == reported[body["request_id"]] for body in sends))
        self.assertEqual([body["code"] for body in sends if body["request_id"] == "r5"], ["CANCELLED_BEFORE_SUBMISSION"] * 2)
        self.assertEqual({t.request_id: self.workflow.get(t.request_id).delivery_status for t in tasks},
                         {t.request_id: "DELIVERED" for t in tasks})
        self.assertEqual({t.request_id: self.workflow.get(t.request_id).outcome for t in tasks}, saved)
        self.assertEqual(self.upstream.modify_price.call_count, posts_before)
        self.upstream.get_item.assert_not_called()

    def test_result_pool_is_separate_and_pricing_tick_does_not_deliver(self):
        self.start(concurrency=1)
        self.workflow.enqueue(self.task)
        self.saved_outcome(self.task, "CONFIRMED")
        with patch.object(self.dispatch.results, "run_once", return_value=False):
            self.assertEqual(self.dispatch.tick(self.now), 0)  # Pricing slots never claim a delivery.
        self.dispatch.drain()
        self.receiver.post.assert_not_called()
        self.assertEqual(self.workflow.get(self.task.request_id).delivery_status, "PENDING")
        threads = []

        def receive(*args, **kwargs):
            threads.append(threading.current_thread().name)
            return response(204)

        self.receiver.post.side_effect = receive
        self.assertEqual(self.deliver(self.dispatch.results), 1)
        self.assertTrue(threads[0].startswith("result"))
        self.assertEqual(self.workflow.get(self.task.request_id).delivery_status, "DELIVERED")

    def test_blocked_pricing_does_not_stop_results(self):
        entered, release = Event(), Event()

        def slow(*args):
            entered.set()
            release.wait(5)
            return quote("49.99")

        results = self.start(concurrency=1)
        other = replace(self.task, request_id="busy", approval_id="busy", seller_sku="busy")
        self.workflow.enqueue(other)
        self.workflow.enqueue(self.task)
        self.saved_outcome(self.task, "NO_CHANGE")
        self.upstream.get_item.side_effect = slow
        try:
            with patch.object(results, "run_once", return_value=False):
                self.dispatch.tick(self.now)
            self.assertTrue(entered.wait(2))
            self.assertTrue(results.run_once(self.now))
            until = time.monotonic() + 2
            while self.workflow.get(self.task.request_id).delivery_status != "DELIVERED" and time.monotonic() < until:
                time.sleep(0.01)
            self.assertEqual(self.workflow.get(self.task.request_id).delivery_status, "DELIVERED")
        finally:
            release.set()
            self.dispatch.drain()

    def test_ack_kept_when_writeback_fails(self):
        results = self.start()
        self.workflow.enqueue(self.task)
        self.saved_outcome(self.task, "CONFIRMED")
        original = self.workflow.store.save
        failed = []

        def flaky(state, **kwargs):
            if state.delivery_status == "DELIVERED" and not failed:
                failed.append(True)
                raise pymysql.err.OperationalError("database is locked")
            return original(state, **kwargs)

        with patch.object(self.workflow.store, "save", side_effect=flaky):
            self.assertEqual(self.deliver(results), 1)
            self.assertEqual(self.workflow.get(self.task.request_id).delivery_status, "PENDING")
            # The DB domain is protected; probes recover it before the saved acknowledgement is written.
            for _ in range(5):
                if self.workflow.get(self.task.request_id).delivery_status == "DELIVERED":
                    break
                self.now += 30
                self.dispatch.tick(self.now)
                self.dispatch.drain()
        self.receiver.post.assert_called_once()
        self.assertEqual(self.workflow.get(self.task.request_id).delivery_status, "DELIVERED")

    def test_disabled_callback_has_no_result_worker(self):
        self.workflow._result_client = None
        results = self.start()
        self.workflow.enqueue(self.task)
        with tx(self.pool) as db:
            db.execute("UPDATE pricing_tasks SET outcome=%s, delivery_status='DISABLED', next_attempt_at=NULL",
                       (json.dumps({"request_id": self.task.request_id, "status": "CONFIRMED"}),))
        self.assertFalse(results.run_once(self.now))
        self.assertIsInstance(results, ResultDispatcher)
        self.receiver.post.assert_not_called()
