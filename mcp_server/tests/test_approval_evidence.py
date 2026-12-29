from unittest.mock import patch

import pymysql

from integrations.sp_http import UpstreamError
from pricing import approval
from pricing.contract import PricingTask
from pricing.operations import TaskAdmin
from pricing.workflow import PricingWorkflow
from pricing.service import PricingService
from pricing.store import ExecutionStore
from pricing.db.tx import tx
from test_update import PricingCase, quote


class EvidenceTests(PricingCase):
    def evidence(self):
        return tuple(self.direct("SELECT stage, consumption, pending FROM approval_executions "
                                 "WHERE request_id='r'")[0])

    def test_crash_after_post_then_new_ids(self):
        def crash(*args):
            self.assertEqual(self.evidence(), ("SUBMITTING", "LOCKED", 1))
            raise SystemExit

        self.http.modify_price.side_effect = crash
        with self.assertRaises(SystemExit):
            self.update()
        self.store = self.execution_store()
        self.service = PricingService(self.http, self.store)
        self.store.recover_on_start()
        self.store.recover_on_start()
        self.assertEqual(self.evidence(), ("UNKNOWN", "LOCKED", 1))
        self.assertEqual(self.update(request_id="other", approval_id="new")["code"], "LISTING_BUSY")
        self.http.get_item.return_value = quote("42.99")
        self.query(request_id="r")
        self.assertEqual(self.evidence(), ("SENT", "CONSUMED", 0))
        self.assertEqual(self.update(request_id="again")["code"], "APPROVAL_CONSUMED")
        self.http.modify_price.assert_called_once()

    def test_known_not_sent_survives_receipt_retry(self):
        self.http.modify_price.side_effect = UpstreamError("blocked", http_status=401, known_not_submitted=True)
        original = self.store.put_result

        def fail_receipt(client, rid, expected, *args, **kwargs):
            if expected == "SUBMITTING":
                raise pymysql.err.OperationalError()
            return original(client, rid, expected, *args, **kwargs)

        with patch.object(self.store, "put_result", side_effect=fail_receipt):
            with self.assertRaises(pymysql.err.OperationalError):
                self.update()
        self.service.flush_receipt("client", "r")
        self.assertEqual(self.evidence(), ("NOT_SENT", "AVAILABLE", 0))
        self.http.modify_price.side_effect = None
        self.assertTrue(self.update(request_id="other")["ok"])

    def test_precheck_rejection_allows_identical_retry(self):
        self.update(expected_current_price="48")
        self.assertEqual(self.evidence(), ("NOT_SENT", "AVAILABLE", 0))
        self.http.get_item.return_value = quote("48")
        self.assertTrue(self.update(request_id="other", expected_current_price="48.00")["ok"])

    def test_amazon_rejection_consumes_even_without_id(self):
        self.http.modify_price.return_value = {"status": "INVALID"}
        self.update()
        self.assertEqual(self.evidence(), ("SENT", "CONSUMED", 0))
        self.assertEqual(self.update(request_id="other")["code"], "APPROVAL_CONSUMED")
        self.assertFalse(self.store.put_result("client", "r", "SUBMITTING", "FAILED", {}))
        self.assertEqual(self.evidence(), ("SENT", "CONSUMED", 0))

    def test_accepted_and_readback_rejection(self):
        self.update()
        self.assertEqual(self.evidence(), ("SENT", "CONSUMED", 1))
        issue = dict(severity="ERROR", submissionId="s1", attributeNames=["our_price"])
        self.http.get_item.return_value = quote(issues=[issue])
        self.query(request_id="r")
        self.assertEqual(self.evidence(), ("SENT", "CONSUMED", 0))

    def test_timeout_remains_locked(self):
        self.http.modify_price.side_effect = UpstreamError("timeout")
        self.update()
        self.query(request_id="r")
        self.assertEqual(self.evidence(), ("UNKNOWN", "LOCKED", 1))
        self.assertEqual(self.update(request_id="other")["code"], "LISTING_BUSY")

    def test_legacy_inventory_is_read_only_and_redacted(self):
        self.update()
        with tx(self.pool) as db:
            db.execute("DELETE FROM approval_executions")
            rows = approval.review_inventory(db)
            self.assertEqual(rows, [(1, "MISSING_APPROVAL", "SUBMITTED")])
            db.execute("DELETE FROM execution_events WHERE status='SUBMITTING'")
            self.assertEqual(approval.review_inventory(db)[0][1], "INCOMPLETE_HISTORY")
            self.assertEqual(db.execute("SELECT count(*) FROM approval_executions").fetchone()[0], 0)

    def test_inventory_detects_contradictory_evidence(self):
        self.update()
        with tx(self.pool) as db:
            self.assertEqual(approval.review_inventory(db), [])
            db.execute("UPDATE approval_executions SET fingerprint='bad'")
            self.assertEqual(approval.review_inventory(db)[0][1], "FINGERPRINT_MISMATCH")
            db.execute("UPDATE execution_events SET status='UNKNOWN' WHERE status='PRECHECK'")
            self.assertEqual(approval.review_inventory(db)[0][1], "INCOMPLETE_HISTORY")

    def test_precheck_exhaustion_preserves_reuse(self):
        now = 0
        worker = PricingWorkflow(self.service, self.access, clock=lambda: now)
        worker.enqueue(PricingTask(**self.target, request_id="r", approval_id="a", operator_id="o", new_price="42.99"))
        self.http.get_item.side_effect = UpstreamError("timeout")
        for now in (0, 2, 7, 17):
            self.assertTrue(worker.run_once())
        self.assertEqual(self.evidence(), ("NOT_SENT", "AVAILABLE", 0))
        self.http.get_item.side_effect = None
        self.assertTrue(self.update(request_id="other")["ok"])

    def test_manual_review_cannot_consume_or_release_without_evidence(self):
        now = 0
        self.service = PricingService(self.http, self.store, clock=lambda: now)
        worker = PricingWorkflow(self.service, self.access, clock=lambda: now)
        worker.enqueue(PricingTask(**self.target, request_id="r", approval_id="a", operator_id="o", new_price="42.99"))
        # 旧版本留下的未决任务：到期后商品仍被占用，只能人工处理。
        with patch.object(ExecutionStore, "release_unresolved", lambda *args, **kwargs: "FREE"):
            for now in (0, 5, 10, 20, 900):
                self.assertTrue(worker.run_once())
        admin = TaskAdmin(self.service, self.access, can_resend=False, clock=lambda: now)
        with self.assertRaises(ValueError):
            admin.review("r", "operator", "REJECTED", "ticket")
        self.assertEqual(self.evidence(), ("SENT", "CONSUMED", 1))
        issue = dict(severity="ERROR", submissionId="s1", attributeNames=["our_price"])
        self.http.get_item.return_value = quote(issues=[issue])
        self.assertEqual(admin.recheck("r", "operator")["status"], "REJECTED")
        admin.review("r", "operator", "REJECTED", "ticket")
        self.assertEqual(self.evidence(), ("SENT", "CONSUMED", 0))
        self.assertEqual(worker.get("r").outcome["status"], "UNKNOWN")
        self.http.modify_price.assert_called_once()
