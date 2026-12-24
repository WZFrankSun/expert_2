import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

from dbcase import MySQLTestCase
from pricing import notices
from pricing.notice_store import NoticeStore
from test_notice_store import event


class SpoolTests(MySQLTestCase):
    def setUp(self):
        super().setUp()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        self.volume = root / "volume"
        self.volume.mkdir(mode=0o700)
        (self.volume / ".volume-id").write_text("test")
        self.store = NoticeStore(self.pool)
        self.assertTrue(hasattr(notices, "NoticeIngress"))
        self.ingress = self.restart()

    def restart(self):
        return notices.NoticeIngress(self.store, self.volume, "test")

    def test_spool_crash_matrix(self):
        for stage in ("write", "sync", "publish", "barrier"):
            item = replace(event(), event_id=stage)
            with self.subTest(stage=stage), patch.object(self.store, "insert", return_value="UNAVAILABLE"):
                with patch.object(self.store, "insert", return_value="STORED"):
                    self.assertEqual(self.ingress.save(item), "STORED")
                with patch.object(self.ingress.files, "_" + stage, side_effect=OSError):
                    self.assertFalse(self.ingress.save(item).reliable)
                self.assertIn(self.restart().save(item), ("SPOOLED", "DUPLICATE_SPOOL"))
        self.assertEqual(self.ingress.reconcile("other"), 0)
        with patch.object(self.store, "insert", return_value="UNKNOWN"):
            self.assertEqual(self.ingress.reconcile("test"), 0)
        with patch.object(self.ingress.files, "complete", side_effect=OSError):
            self.assertEqual(self.ingress.reconcile("test"), 0)
        self.assertEqual(self.restart().reconcile("test"), 4)
        self.assertEqual(self.restart().reconcile("test"), 0)
        self.assertEqual(self.store.backlog("test"), {"PENDING": 4})
        with self.store.transaction() as db:
            for row in db.execute("SELECT * FROM exception_notices"):
                self.assertEqual(self.store._event(row).payload, event().payload)

    def test_preexisting_database_conflict_cannot_be_spooled(self):
        self.assertEqual(self.store.insert(event()), "STORED")
        wrong = replace(event(), payload=b"different")
        self.assertEqual(self.ingress.save(wrong), "CONFLICT")
        with patch.object(self.store, "insert", return_value="UNAVAILABLE"):
            self.assertFalse(self.restart().save(wrong).reliable)
        self.assertEqual(self.restart().save(event()), "DUPLICATE_DB")

    def test_cross_path_conflict(self):
        self.assertEqual(self.ingress.save(event()), "STORED")
        with patch.object(self.store, "insert", return_value="UNAVAILABLE"):
            self.assertEqual(self.restart().save(replace(event(), payload=b"different")), "CONFLICT")
            second = replace(event(), event_id="second")
            self.assertEqual(self.ingress.save(second), "SPOOLED")
            self.assertEqual(self.restart().save(second), "DUPLICATE_SPOOL")
        self.assertEqual(self.restart().save(replace(second, source_id="other")), "CONFLICT")
        self.assertEqual(self.ingress.reconcile("test"), 1)
        self.assertEqual(self.ingress.save(second), "DUPLICATE_DB")

    def test_missing_mount_corruption_and_uncertain(self):
        with patch.object(self.store, "insert", return_value="UNKNOWN"):
            self.assertEqual(self.ingress.save(replace(event(), event_id="uncertain")), "UNKNOWN")
        self.assertFalse(list(self.volume.glob("*.pending")))
        with patch.object(self.store, "insert", return_value="UNAVAILABLE"):
            self.assertEqual(self.ingress.save(event()), "SPOOLED")
        next(self.volume.glob("*.pending")).write_bytes(b"partial")
        self.assertFalse(self.ingress.save(event()).reliable)
        self.assertEqual(self.ingress.reconcile("test"), 0)
        (self.volume / ".volume-id").unlink()
        self.assertFalse(self.ingress.save(replace(event(), event_id="new")).reliable)
        self.assertEqual(self.store.backlog("test"), {})
