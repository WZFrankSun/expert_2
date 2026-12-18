import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from pathlib import Path
from threading import Barrier

from pricing import notices, notice_store


def event():
    return notices.NoticeEvent("ev1", "P1", "test", "PAUSE", None, 1.0, "DB", "offline", b'{"event_id":"ev1"}')


class NoticeTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.path = Path(tmp.name) / "test.db"
        self.store = notice_store.NoticeStore(self.path, clock=lambda: 2.0)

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
        with self.store.transaction() as db:
            db.execute("CREATE TRIGGER broken BEFORE INSERT ON exception_notice_events BEGIN SELECT RAISE(ABORT,'fail'); END")
        self.assertNotIn(self.store.insert(event()), ("STORED", "DUPLICATE_DB"))
        self.assertEqual(self.store.backlog("test"), {})
        with self.store.transaction() as db:
            db.execute("DROP TRIGGER broken")
        self.assertEqual(self.store.insert(event()), "STORED")
        with self.store.transaction() as db:
            db.execute("UPDATE exception_notices SET original=x'00'")
        self.assertEqual(self.store.insert(event()), "UNKNOWN")
        self.path.write_bytes(b"bad sqlite file")
        self.assertEqual(self.store.insert(event()), "UNKNOWN")

    def test_message_requires_request(self):
        with self.assertRaises(ValueError):
            replace(event(), source="P3", request_id=" ")
        self.assertEqual(self.store.insert(replace(event(), source="P3", request_id="abc")), "STORED")
