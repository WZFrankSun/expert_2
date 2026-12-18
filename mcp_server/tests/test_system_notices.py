"""P1 fault transitions become one durable notice each, through the shared P1/P3 ingress."""

import json
import sqlite3
from contextlib import closing
from unittest.mock import patch

from integrations.result_http import DeliveryAttempt
from pricing.dispatch import Dispatcher
from pricing.fault_store import FaultStore
from pricing.faults import FaultController
from pricing.notice_delivery import NoticeWorker
from pricing.notice_store import NoticeStore
from pricing.notices import NoticeIngress, SaveReceipt, SystemEvents, SystemNoticePublisher
from test_workflow import WorkflowCase


class SystemNoticeTests(WorkflowCase):
    source = "offline-env"

    def build(self):
        store = FaultStore(self.path, self.source)
        controller = FaultController(store, self.policy)
        notices = NoticeStore(self.path)
        ingress = NoticeIngress(notices, store.files.root, store.files.volume_id)
        return controller, SystemNoticePublisher(store, ingress, SystemEvents(self.source)), notices

    def rows(self):
        with closing(sqlite3.connect(self.path)) as db:
            db.row_factory = sqlite3.Row
            tables = {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            if "exception_notices" not in tables:
                return []
            return [dict(r) for r in db.execute("SELECT event_id, original, status FROM exception_notices ORDER BY rowid")]

    def payloads(self):
        from pricing.notices import NoticeEvent
        return [json.loads(NoticeEvent.decode(r["original"]).payload) for r in self.rows()]

    def recover(self, controller, domain, start):
        for t in (start, start + 30):
            self.assertTrue(controller.allow(domain, t, probe=True))
            controller.observe(domain, "SUCCESS", t)

    def test_transition_dedup_without_recursion(self):
        controller, publisher, notices = self.build()
        for i in range(500):  # 500 tasks observe the same upstream fault.
            controller.observe("GET", "5XX", 100 + i / 1000)
        publisher.flush()
        publisher.flush()
        self.recover(controller, "GET", 131)
        publisher.flush()
        bodies = self.payloads()
        opened = [b["event_id"] for b in bodies if b["event_type"] == "SYSTEM_FAULT"]
        recovered = [b["event_id"] for b in bodies if b["event_type"] == "SYSTEM_RECOVERY"]
        self.assertEqual(len(set(opened)), 1)
        self.assertEqual(len(recovered), 1)
        self.assertNotEqual(recovered[0], opened[0])
        self.assertEqual(bodies[0]["error_code"], "GET_UPSTREAM_5XX")
        self.assertEqual(bodies[0]["failures"], 5)
        self.assertIsNone(bodies[0]["request_id"])
        self.assertEqual(bodies[1]["error_code"], "GET_RECOVERED")

        # The notice endpoint keeps failing: no new fault facts and no recursive notices.
        journal = len(controller.store.events)
        client = type("Failing", (), {"send": lambda self, payload: DeliveryAttempt(False, True, 503, "HTTP_503")})()
        worker = NoticeWorker(notices, self.source, client)
        for step in range(6):
            with patch.object(notices, "clock", return_value=200 + step * 20):
                worker.run_once(200 + step * 20)
        publisher.flush()
        self.assertEqual(len(controller.store.events), journal)
        self.assertEqual(len(self.rows()), 2)

    def test_restart_replays_same_original(self):
        controller, publisher, _ = self.build()
        controller.observe("DB", "DB_ERROR", 50)
        self.assertEqual(publisher.flush(), 1)
        before = self.rows()
        _, publisher, _ = self.build()  # Restart: cursor lost, journal replayed.
        self.assertEqual(publisher.flush(), 1)
        self.assertEqual(self.rows(), before)
        self.assertEqual(self.payloads()[0]["error_code"], "DB_STORAGE_ERROR")

    def test_database_down_spools_then_reconciles(self):
        controller, publisher, notices = self.build()
        controller.observe("DB", "DB_ERROR", 50)
        with patch.object(notices, "insert", return_value=SaveReceipt.UNAVAILABLE):
            self.assertEqual(publisher.flush(), 1)
        self.assertEqual(self.rows(), [])
        publisher.flush()
        self.assertEqual(len(self.rows()), 1)
        self.assertEqual(publisher.flush(), 0)

    def test_unsaved_transition_is_retried(self):
        controller, publisher, notices = self.build()
        controller.observe("RESULT", "AUTH", 10)
        with patch.object(publisher.ingress, "save", return_value=SaveReceipt.FAILED):
            self.assertEqual(publisher.flush(), 0)
        with patch.object(publisher.ingress, "save", side_effect=OSError("volume")):
            self.assertEqual(publisher.flush(), 0)
        self.assertEqual(publisher.flush(), 1)
        self.assertEqual(self.payloads()[0]["error_code"], "RESULT_AUTH_FAILED")

    def test_item_errors_skip_and_rate_limit_merges(self):
        controller, publisher, _ = self.build()
        controller.observe("GET", "ITEM", 1)
        controller.observe("POST", "5XX", 2)  # Below threshold: no protection, no system notice.
        controller.observe("POST", "SUCCESS", 3)
        for t in (4, 5, 6):
            controller.observe("RESULT", "429", t)
        controller.observe("RESULT", "SUCCESS", 7)  # Not journaled; the next 429 continues the same run.
        controller.observe("RESULT", "5XX", 8)
        controller.observe("RESULT", "429", 9)
        publisher.flush()
        self.assertEqual([b["error_code"] for b in self.payloads()], ["RESULT_RATE_LIMITED"] * 2)
        self.assertEqual(len({b["event_id"] for b in self.payloads()}), 2)

    def test_pause_limit_notice(self):
        controller, publisher, _ = self.build()
        controller.observe("DB", "DB_ERROR", 0)
        controller.store.mark_db_timeout(1800, 1800)
        publisher.flush()
        self.assertEqual([b["error_code"] for b in self.payloads()], ["DB_STORAGE_ERROR", "DB_PAUSE_LIMIT"])

    def test_capture_is_deterministic(self):
        events = SystemEvents(self.source)
        first = events.capture("POST", "OPENED", 12.5, failures=5, outcome="TIMEOUT")
        self.assertEqual(first, events.capture("POST", "OPENED", 12.5, failures=5, outcome="TIMEOUT"))
        self.assertEqual((first.source, first.source_id, first.request_id), ("P1", self.source, None))
        body = json.loads(first.payload)
        self.assertEqual(set(body), {"event_id", "event_type", "request_id", "error_code", "error_message",
                                     "failed_at", "domain", "failures"})
        self.assertEqual((body["error_code"], body["failed_at"]), ("POST_TIMEOUT", "1970-01-01T00:00:12.500000+00:00"))
        self.assertNotEqual(first.event_id, events.capture("POST", "RECOVERED", 12.5).event_id)
        with self.assertRaises(ValueError):
            events.capture("NOTICE", "OPENED", 1)

    def test_dispatcher_publishes_on_tick(self):
        dispatch = Dispatcher(self.workflow)
        self.addCleanup(dispatch.close)
        dispatch.faults.observe("RESULT", "AUTH", self.now)
        dispatch.tick(self.now)
        dispatch.drain()
        self.assertEqual([b["error_code"] for b in self.payloads()], ["RESULT_AUTH_FAILED"])
        self.upstream.modify_price.assert_not_called()
