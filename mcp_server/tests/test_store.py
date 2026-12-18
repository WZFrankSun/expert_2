import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

from pricing.contract import resolve_target
from pricing.store import ExecutionStore


def result(status):
    return {"ok": True, "code": status, "message": "", "retryable": False,
            "data": {"execution_status": status}}


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.dir = self.enterContext(tempfile.TemporaryDirectory())
        self.path = Path(self.dir) / "state.sqlite3"
        self.store = ExecutionStore(self.path)
        self.target = resolve_target("H4-A1", "demo", "FR")

    def claim(self, request_id="r", fingerprint="a", approval_id="approval"):
        initial = result("PRECHECK")
        initial["data"]["approval_id"] = approval_id
        return self.store.claim("client", request_id, fingerprint, self.target, initial)

    def test_replay_conflict_and_client_scope(self):
        self.assertEqual(self.claim().kind, "claimed")
        self.assertEqual(self.claim().kind, "replay")
        self.assertEqual(self.claim(fingerprint="b").kind, "conflict")
        self.assertIsNone(self.store.get("another-client", "r"))

    def test_only_one_active_request_per_target(self):
        barrier = Barrier(2)

        def claim(request_id):
            barrier.wait(timeout=3)
            return self.claim(request_id).kind

        with ThreadPoolExecutor(2) as workers:
            self.assertEqual(sorted(workers.map(claim, ("a", "b"))), ["busy", "claimed"])

    def test_transient_precheck_can_be_reclaimed(self):
        self.claim()
        self.assertTrue(self.store.put_result(
            "client", "r", "PRECHECK", "PRECHECK", result("PRECHECK"), retry_precheck=True,
        ))
        self.assertEqual(self.claim().kind, "claimed")

    def test_restart_unknown_retains_lock_until_terminal(self):
        self.claim()
        self.store.put_result("client", "r", "PRECHECK", "SUBMITTING", result("SUBMITTING"))
        new_store = ExecutionStore(self.path)
        new_store.recover_on_start()
        recovered = new_store.get("client", "r")
        self.assertEqual(recovered.status, "UNKNOWN")
        self.assertEqual(recovered.result["code"], "PRICE_UPDATE_UNKNOWN")
        self.assertEqual(self.claim("another").kind, "busy")
        self.assertTrue(new_store.put_result("client", "r", "UNKNOWN", "CONFIRMED", result("CONFIRMED")))
        self.assertFalse(new_store.put_result("client", "r", "UNKNOWN", "REJECTED", result("REJECTED")))
        self.assertEqual(self.claim("another").kind, "approval_consumed")
        self.assertEqual(self.claim("another", approval_id="fresh").kind, "claimed")
