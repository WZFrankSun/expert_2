"""One serving instance owns recovery, the notice spool and the single notice sender."""

import json
import sqlite3
import tempfile
import unittest
from contextlib import closing
from pathlib import Path
from unittest.mock import Mock, patch

from starlette.testclient import TestClient

from integrations.exception_http import json_acknowledgement
from mcp_server.server import build_app
from mcp_server.settings import load_settings
from pricing.control_store import ControlStore
from pricing.notice_delivery import NoticeWorker
from pricing.notice_store import NoticeStore
from pricing.notices import NoticeEvent, NoticeIngress, SaveReceipt
from pricing.operations import TaskAdmin
from pricing.service import PricingService
from pricing.store import ExecutionStore


def notice(event_id="v1:life:p1:DB:OPENED:1.0", source="life"):
    body = json.dumps({"event_id": event_id}).encode()
    return NoticeEvent(event_id, "P1", source, "SYSTEM_FAULT", None, 1.0, "DB_STORAGE_ERROR", "fault", body)


class LifecycleTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.volume = self.root / "state"
        self.volume.mkdir()
        (self.volume / ".volume-id").write_text("life-volume", encoding="utf8")
        self.env = dict(
            SP_BASE_URL="https://invalid.example", SP_API_KEY="test", MCP_CLIENT_ID="client",
            MCP_ENABLED="false", WORKFLOW_ENABLED="true", MCP_READ_ENABLED="true", MCP_WRITE_ENABLED="true",
            MCP_ALLOWED_SHOPS="H4-A1", MCP_ALLOWED_MARKETPLACES="FR", MCP_DB_PATH=str(self.root / "p.sqlite3"),
            WORKFLOW_STATE_DIR=str(self.volume), NOTICE_VOLUME_ID="life-volume", NOTICE_SOURCE_ID="life",
            EXCEPTION_CALLBACK_ENABLED="true", EXCEPTION_CALLBACK_URL="https://notice.invalid/exception",
            EXCEPTION_CALLBACK_TOKEN="notice-token", EXCEPTION_SUCCESS_CODE="0", EXCEPTION_RETRY_CODES="50001",
        )

    def app(self, **changes):
        settings = load_settings(self.env | changes)
        service = PricingService(Mock(), ExecutionStore(settings.db_path))
        return settings, build_app(settings, service)

    def test_startup_once_and_safe_stop(self):
        recovered, workers = [], []
        original = ExecutionStore.recover_on_start

        def recover(store):
            recovered.append(store.path)
            return original(store)

        async def run(worker):
            workers.append(worker.source_id)

        settings, first = self.app()
        _, second = self.app()
        with patch.object(ExecutionStore, "recover_on_start", recover), patch.object(NoticeWorker, "run", run):
            with TestClient(first):
                with self.assertRaises(RuntimeError), TestClient(second):
                    self.fail("a second instance must not start")
            self.assertEqual((len(recovered), workers), (1, ["life"]))
            ControlStore(settings.db_path).set_paused(True, "ops")
            NoticeStore(settings.db_path).insert(notice())
            _, again = self.app()
            with TestClient(again):
                pass
        self.assertEqual(len(recovered), 2)
        self.assertEqual(ControlStore(settings.db_path).current()[0], True)
        self.assertEqual(NoticeStore(settings.db_path).backlog("life"), {"PENDING": 1})

    def test_disabled_sender_still_keeps_notices(self):
        env = {k: v for k, v in self.env.items() if not k.startswith("EXCEPTION_")}
        self.env = env
        workers = []

        async def run(worker):
            workers.append(worker)

        settings, app = self.app()
        self.assertIsNone(settings.exception_callback_url)
        with patch.object(NoticeWorker, "run", run), TestClient(app):
            pass
        self.assertEqual(workers, [])

    def test_startup_reconciles_spooled_notices(self):
        settings = load_settings(self.env)
        store = NoticeStore(settings.db_path)
        ingress = NoticeIngress(store, self.volume, "life-volume")
        with patch.object(store, "insert", return_value=SaveReceipt.UNAVAILABLE):
            self.assertEqual(ingress.save(notice()), SaveReceipt.SPOOLED)
        self.assertEqual(store.backlog("life"), {})

        async def idle(worker):
            return None

        _, app = self.app()
        with patch.object(NoticeWorker, "run", idle), TestClient(app):
            pass
        self.assertEqual(store.backlog("life"), {"PENDING": 1})

    def test_settings_validation(self):
        for change, message in (
            ({"EXCEPTION_CALLBACK_URL": ""}, "EXCEPTION_CALLBACK_URL"),
            ({"EXCEPTION_CALLBACK_TOKEN": ""}, "EXCEPTION_CALLBACK_TOKEN"),
            ({"EXCEPTION_SUCCESS_CODE": ""}, "EXCEPTION_SUCCESS_CODE"),
            ({"EXCEPTION_SUCCESS_CODE": "ok"}, "integers"),
            ({"EXCEPTION_RETRY_CODES": "0"}, "distinct"),
            ({"EXCEPTION_CALLBACK_URL": "https://user:pw@notice.invalid/x"}, "EXCEPTION_CALLBACK_URL"),
            ({"WORKFLOW_ENABLED": "false", "MCP_ENABLED": "true", "MCP_CLIENT_TOKEN": "t"}, "WORKFLOW_ENABLED"),
        ):
            with self.subTest(change=change), self.assertRaisesRegex(ValueError, message):
                load_settings(self.env | change)
        settings = load_settings(self.env)
        self.assertEqual((settings.exception_success_code, settings.exception_retry_codes), (0, frozenset({50001})))
        self.assertEqual(settings.notice_source_id, "life")
        self.assertNotIn("notice-token", repr(settings))
        default = load_settings({k: v for k, v in self.env.items() if k != "NOTICE_SOURCE_ID"})
        self.assertEqual(default.notice_source_id, "client")

    def test_json_acknowledgement(self):
        ack = json_acknowledgement(0, frozenset({50001}))
        self.assertIs(ack(b'{"code":0,"message":"ok"}'), True)
        self.assertEqual(ack(b'{"code":50001}'), "RETRY")
        for body in (b'{"code":"0"}', b'{"code":40001}', b"[]", b"", b"not json", b'{"code":true}'):
            self.assertIs(ack(body), False)

    def test_health_reports_notices_and_fault_domains(self):
        settings = load_settings(self.env)
        service = PricingService(Mock(), ExecutionStore(settings.db_path))
        NoticeStore(settings.db_path).insert(notice())
        with closing(sqlite3.connect(settings.db_path)) as db, db:
            db.execute("CREATE TABLE fault_facts (source TEXT, seq INTEGER, body TEXT, PRIMARY KEY(source, seq))")
            for seq, (domain, opened) in enumerate((("GET", 5.0), ("DB", 6.0), ("GET", None)), 1):
                body = {"domain": domain, "state": {"opened_at": opened}, "at": seq}
                db.execute("INSERT INTO fault_facts VALUES (?,?,?)", ("life", seq, json.dumps(body)))
        health = TaskAdmin(service, settings.access, notice_source="life").health()
        self.assertEqual(health["notice_backlog"], {"PENDING": 1})
        self.assertEqual(health["fault_domains"], {"GET": "CLOSED", "DB": "OPEN"})
        self.assertNotIn("notice-token", json.dumps(health))
