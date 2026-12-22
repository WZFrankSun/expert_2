import io
import json
import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import redirect_stdout
from pathlib import Path
from unittest.mock import Mock, patch

from integrations.result_http import DeliveryAttempt
from mcp_server import admin
from pricing.notice_delivery import NoticeWorker
from dbcase import MySQLTestCase
from pricing.notice_store import NoticeStore
from test_notice_store import event


class AdminTests(MySQLTestCase):
    def setUp(self):
        super().setUp()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "notices.db"
        self.store = NoticeStore(self.pool, clock=lambda: 1)
        self.store.insert(event())
        self.client = Mock()
        self.client.send.return_value = DeliveryAttempt(False, False, 403)
        NoticeWorker(self.store, "test", self.client).run_once(1)

    def test_resend_saved_event_only(self):
        from pricing.notice_admin import NoticeAdmin
        ops = NoticeAdmin(self.store, "test")

        def enqueue(actor):
            try:
                ops.resend("ev1", actor)
                return True
            except ValueError:
                return False

        with ThreadPoolExecutor(2) as pool:
            self.assertEqual(sum(pool.map(enqueue, ("a", "b"))), 1)
        self.assertEqual(ops.status("ev1")["status"], "PENDING")
        self.assertFalse(ops.failed())
        self.client.send.return_value = DeliveryAttempt(False, True, 503)
        worker = NoticeWorker(NoticeStore(self.pool, clock=lambda: 2), "test", self.client)
        self.assertTrue(worker.run_once(2))
        self.assertFalse(worker.run_once(100))
        self.assertEqual(ops.failed()[0]["manual_attempts"], 1)
        self.assertEqual(ops.status("ev1")["attempts"], 1)
        self.assertEqual([c.args[0] for c in self.client.send.call_args_list], [event().payload] * 2)
        actions = ops.history("ev1")[-3:]
        self.assertEqual([r["action"] for r in actions], ["RESEND_PENDING", "SENDING", "FAILED"])
        self.assertEqual(len({r["actor"] for r in actions}), 1)
        self.assertIn(actions[0]["actor"], ("a", "b"))

    def test_source_and_state_guards(self):
        from pricing.notice_admin import NoticeAdmin
        other = NoticeAdmin(self.store, "other")
        self.assertFalse(other.failed())
        for op in (other.history, other.status, lambda key: other.resend(key, "admin")):
            with self.assertRaises(ValueError):
                op("ev1")
        ops = NoticeAdmin(self.store, "test")
        with self.assertRaises(ValueError):
            ops.resend("ev1", " ")
        ops.resend("ev1", "admin")
        self.client.send.return_value = DeliveryAttempt(True, False)
        NoticeWorker(self.store, "test", self.client).run_once(1)
        self.assertEqual(ops.status("ev1")["status"], "SENT")
        with self.assertRaises(ValueError):
            ops.resend("ev1", "admin")

    def test_cli_no_business_clients(self):
        env = {**self.db_env(), "NOTICE_SOURCE_ID": "test"}
        with patch.dict(os.environ, env, clear=True), patch.object(admin, "PricingService") as service, \
                patch.object(admin, "SpHttpClient") as http, patch.object(admin, "load_settings") as settings:
            for args in (["exception-failed"], ["exception-status", "ev1"], ["exception-history", "ev1"],
                         ["exception-resend", "ev1", "--operator", "admin"]):
                with redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(admin.main(args), 0)
                self.assertTrue(json.loads(output.getvalue()))
                self.assertNotIn("payload", output.getvalue())
            service.assert_not_called()
            http.assert_not_called()
            settings.assert_not_called()
        self.assertEqual(self.client.send.call_count, 1)
