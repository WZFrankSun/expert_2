import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from threading import Barrier

from dbcase import MySQLTestCase
from pricing import notices, notice_store


def event():
    return notices.NoticeEvent("ev1", "P1", "test", "PAUSE", None, 1.0, "DB", "offline", b'{"event_id":"ev1"}')


class NoticeTests(MySQLTestCase):
    def setUp(self):
        super().setUp()
        self.store = notice_store.NoticeStore(self.pool, clock=lambda: 2.0)

    def test_atomic_event_insert(self):
        barrier = Barrier(2)

        def insert(_):
            barrier.wait()
            return self.store.insert(event())

        with ThreadPoolExecutor(2) as pool:
            self.assertEqual(sorted(pool.map(insert, range(2))), ["DUPLICATE_DB", "STORED"])
        self.assertEqual(self.store.backlog("test"), {"PENDING": 1})
        self.assertEqual(self.store.backlog("other"), {})
        for changes in (dict(payload=b"changed"), dict(source_id="other"), dict(occurred_at=3.0)):
            self.assertEqual(self.store.insert(replace(event(), **changes)), "CONFLICT")
        with self.store.transaction() as db:
            self.assertEqual(db.execute("SELECT COUNT(*) FROM exception_notice_events").fetchone()[0], 1)
            db.execute("UPDATE exception_notices SET status='SENT', attempts=3, due=NULL")
        self.assertEqual(self.store.insert(event()), "DUPLICATE_DB")
        self.assertEqual(self.store.backlog("test"), {})
        with self.store.transaction() as db:
            self.assertEqual(tuple(db.execute("SELECT attempts, due FROM exception_notices").fetchone()), (3, None))

    def test_rollback_and_corruption(self):
        self.direct("""CREATE TRIGGER broken BEFORE INSERT ON exception_notice_events FOR EACH ROW
                       SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'fail'""")
        self.assertNotIn(self.store.insert(event()), ("STORED", "DUPLICATE_DB"))
        self.assertEqual(self.store.backlog("test"), {})  # 审计失败时整个事务回滚，主记录也不残留
        self.direct("DROP TRIGGER broken")
        self.assertEqual(self.store.insert(event()), "STORED")
        self.direct("UPDATE exception_notices SET original=x'00'")
        self.assertEqual(self.store.insert(event()), "UNKNOWN")

    def test_unreachable_database_reports_unavailable(self):
        pool = self.new_pool()
        store = notice_store.NoticeStore(pool, clock=lambda: 2.0)
        pool.close()
        self.assertEqual(store.insert(event()), "UNAVAILABLE")

    def test_commit_uncertain_reports_unknown(self):
        from unittest.mock import patch
        from pricing.db.errors import CommitUncertain
        with patch.object(self.store, "transaction", side_effect=CommitUncertain("lost")):
            self.assertEqual(self.store.insert(event()), "UNKNOWN")

    def test_claim_due_skips_rows_locked_by_other_workers(self):
        import threading
        self.store.insert(event())
        self.store.insert(replace(event(), event_id="ev2"))
        held, release = threading.Event(), threading.Event()

        def hold():
            with self.store.transaction() as db:
                db.execute("SELECT event_id FROM exception_notices WHERE event_id='ev1' FOR UPDATE")
                held.set()
                release.wait(5)
        thread = threading.Thread(target=hold)
        thread.start()
        self.assertTrue(held.wait(5))
        try:
            lease = self.store.claim_due("test", 10.0)
        finally:
            release.set()
            thread.join()
        self.assertEqual(lease.event.event_id, "ev2")

    def test_message_requires_request(self):
        with self.assertRaises(ValueError):
            replace(event(), source="P3", request_id=" ")
        self.assertEqual(self.store.insert(replace(event(), source="P3", request_id="abc")), "STORED")
