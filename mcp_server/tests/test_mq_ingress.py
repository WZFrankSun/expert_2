import asyncio
import json
import sqlite3
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from dataclasses import asdict, replace
from unittest.mock import AsyncMock, Mock, patch

from mq.contract import Record, Source
from mq.events import EventStore, NoticeUnknown
from mq.ingress import Dlq, Ingress
from pricing.workflow import PricingWorkflow
from test_workflow import WorkflowCase, quote


class IngressTests(WorkflowCase, unittest.IsolatedAsyncioTestCase):
    def setUp(self):
        super().setUp()
        self.send = AsyncMock()
        self.save = Mock(return_value="STORED")
        self.pool = self.enterContext(ThreadPoolExecutor(max_workers=3))
        self.ingress = Ingress(self.workflow, Dlq(self.send, max_bytes=4096),
                               EventStore(self.save, event_factory=dict), executor=self.pool)

    def record(self, **changes):
        return Record(Source("dev", "v1", "prices"), 0, 5, b"H4-A1|FR|DEMO-SKU",
                      json.dumps({k: v for k, v in asdict(self.task).items() if v is not None} | changes).encode(), 1700000000000)

    async def test_replay_conflict_or_store_failure(self):
        records = [self.record(), self.record(new_price="042.990"), self.record(new_price="41")]
        outcomes = [await self.ingress.handle(r) for r in records]
        self.assertEqual(outcomes, ["ENQUEUED", "DUPLICATE", "ISOLATED"])
        self.assertEqual(self.workflow.get(self.task.request_id).task, self.task)
        self.assertEqual(self.save.call_args.args[0]["error_code"], "REQUEST_ID_CONFLICT")
        self.send.assert_awaited_once()
        self.upstream.get_item.assert_not_called()

    async def test_concurrent_replay(self):
        outcomes = await asyncio.gather(*(self.ingress.handle(self.record()) for _ in range(8)))
        self.assertEqual(outcomes.count("ENQUEUED"), 1)
        self.assertEqual(outcomes.count("DUPLICATE"), 7)
        self.send.assert_not_awaited()

    async def test_marker_and_completed_replay(self):
        first = self.workflow.enqueue(self.task)
        self.assertTrue(first.newly_enqueued)
        self.assertEqual(first, self.workflow.get(self.task.request_id))
        self.assertFalse(self.workflow.get(self.task.request_id).newly_enqueued)
        self.upstream.get_item.return_value = quote("42.99")
        finished = self.run_step()
        self.assertEqual(finished.outcome["status"], "NO_CHANGE")
        self.assertEqual(await self.ingress.handle(self.record()), "DUPLICATE")
        self.assertEqual(self.workflow.get(self.task.request_id), finished)

    async def test_bad_key_requires_durable_receipt(self):
        self.save.return_value = "UNKNOWN"
        with self.assertRaises(NoticeUnknown):
            await self.ingress.handle(replace(self.record(), key=None))
        self.send.assert_awaited_once()
        self.assertIsNone(self.workflow.get(self.task.request_id))

    async def test_corruption_is_not_a_protocol_error(self):
        self.workflow.enqueue(self.task)
        with closing(self.workflow.store.connect()) as db, db:
            db.execute("UPDATE pricing_tasks SET task='{'")
        with self.assertRaises(RuntimeError):
            await self.ingress.handle(self.record())
        replay = self.pricing.update_price(self.access, **asdict(self.task), dry_run=False)
        self.assertEqual(replay["code"], "REQUEST_ID_CONFLICT")
        self.send.assert_not_awaited()

    async def test_contradictory_execution_and_task_are_not_isolated(self):
        self.workflow.enqueue(self.task)
        self.run_step()
        with closing(self.workflow.store.connect()) as db, db:
            db.execute("UPDATE executions SET fingerprint=?", ("0" * 64,))
        with self.assertRaises(RuntimeError):
            await self.ingress.handle(self.record())
        self.send.assert_not_awaited()

    async def test_unexpected_error_and_lock_are_not_isolated(self):
        for error in (sqlite3.OperationalError("locked"), ValueError("internal")):
            with patch.object(self.workflow, "enqueue", side_effect=error) as enqueue:
                with self.assertRaises(type(error)):
                    await self.ingress.handle(self.record())
                enqueue.assert_called_once()
        self.send.assert_not_awaited()

    async def test_other_client_conflict(self):
        other = PricingWorkflow(self.pricing, replace(self.access, client_id="other"))
        other.enqueue(self.task)
        self.assertEqual(await self.ingress.handle(self.record()), "ISOLATED")
        self.assertIsNone(self.workflow.get(self.task.request_id))

    async def test_approval_conflict_is_business_rejection(self):
        self.pricing.update_price(self.access, **asdict(replace(self.task, request_id="first", new_price="49.99")),
                                  dry_run=False)
        self.assertEqual(await self.ingress.handle(self.record()), "ENQUEUED")
        self.assertEqual(self.run_step().outcome["code"], "APPROVAL_CONFLICT")
        self.send.assert_not_awaited()
        self.save.assert_not_called()
