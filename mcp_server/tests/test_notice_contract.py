"""T17 P1/P3 contract: an offset moves only after DLQ ACK and a reliable P1 notice receipt."""

import asyncio
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import Mock

from dbcase import MySQLTestCase
from mq.consumer import ConsumerLoop
from mq.events import EventStore
from mq.ingress import Dlq, Ingress
from mq_fakes import TP, Broker, Env, Trace, notices_at, record, service_at
from pricing.notices import NoticeEvent, SaveReceipt
from pricing.db.tx import tx

_RELIABLE = {SaveReceipt.STORED, SaveReceipt.SPOOLED, SaveReceipt.DUPLICATE_DB, SaveReceipt.DUPLICATE_SPOOL}
_UNCERTAIN = {SaveReceipt.CONFLICT, SaveReceipt.FAILED, SaveReceipt.INCOMPLETE, SaveReceipt.UNKNOWN}


class ReceiptGateTests(MySQLTestCase):
    def setUp(self):
        super().setUp()
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.fixture = Env(self.pool, self.root / "contract")
        self.fixture.local_dir.mkdir()
        self.upstream = Mock()

    def run_once(self, trace, save, *, dlq_ack=True, commit_fault=""):
        workflow = service_at(self.fixture, trace, self.upstream)

        async def send(key, payload):
            if not dlq_ack:
                trace.events.append("no_ack")
                raise TimeoutError()
            trace.dlq.append(key.decode())
            trace.events.append("ack")

        def saving(event):
            result = save(event)
            trace.events.append(f"save:{result}")
            return result

        async def deliver(pool):
            broker = Broker(trace, record(False), commit_fault)
            events = EventStore(saving, event_factory=NoticeEvent, executor=pool)
            loop = ConsumerLoop(broker, Ingress(workflow, Dlq(send, max_bytes=8192), events, executor=pool),
                                probe=Mock(), clock=lambda: trace.now)
            await loop.assigned({TP})
            await loop.step()
            await asyncio.gather(*tuple(loop._workers.values()))
            await loop.revoked({TP})

        with ThreadPoolExecutor(2) as pool:
            workflow.service.store.recover_on_start()
            asyncio.run(deliver(pool))
        return trace

    @staticmethod
    def gate(trace):
        events = trace.events
        commit = events.index("commit") if "commit" in events else None
        saved = next((i for i, e in enumerate(events) if e.startswith("save:")), None)
        before_ack = commit is not None and ("ack" not in events or commit < events.index("ack")
                                             or saved is None or commit < saved)
        receipt = events[saved][5:] if saved is not None else None
        uncertain = commit is not None and receipt not in {str(r) for r in _RELIABLE}
        return int(before_ack), int(uncertain)

    def test_isolation_receipt_gate(self):
        """Eight P1 receipts through an interface stand-in: only the four reliable ones allow a commit."""
        for receipt in SaveReceipt:
            if receipt == SaveReceipt.UNAVAILABLE:
                continue  # Internal to P1: decides the spool path, never returned to P3.
            with self.subTest(receipt=receipt):
                self.reset_data()  # 每个回执从全新的库状态和本地目录开始
                self.fixture = Env(self.pool, self.root / str(receipt))
                self.fixture.local_dir.mkdir()
                trace = self.run_once(Trace(), lambda event, r=receipt: r)
                commit_before_ack, commit_on_uncertain = self.gate(trace)
                self.assertEqual((commit_before_ack, commit_on_uncertain), (0, 0), trace.events)
                self.assertEqual("commit" in trace.events, receipt in _RELIABLE, trace.events)
                self.assertEqual(trace.tasks, 0)
        self.assertEqual(len(_RELIABLE | _UNCERTAIN), 8)

    def test_missing_dlq_ack_never_saves_or_commits(self):
        trace = self.run_once(Trace(), Mock(side_effect=AssertionError("must not save")), dlq_ack=False)
        self.assertNotIn("commit", trace.events)
        self.assertFalse(any(e.startswith("save:") for e in trace.events))

    def test_redelivery_keeps_one_event_with_real_p1(self):
        """Commit is lost twice; the same raw message is redelivered and stored once, byte-identical."""
        trace = Trace()
        notices = notices_at(self.fixture, trace)
        for fault in ("commit_timeout", "commit_timeout", ""):
            self.run_once(trace, notices.save, commit_fault=fault)
        receipts = [e for e in trace.events if e.startswith("save:")]
        self.assertEqual(receipts, ["save:STORED", "save:DUPLICATE_DB", "save:DUPLICATE_DB"])
        self.assertEqual(trace.offset, 1)
        self.assertEqual(len(set(trace.dlq)), 1)
        with tx(self.pool) as db:
            rows = db.execute("SELECT event_id, original, attempts FROM exception_notices").fetchall()
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0][0], trace.dlq[0])
        self.assertEqual(rows[0][2], 0)  # Redelivery never resets or consumes the sending budget.
        self.upstream.get_item.assert_not_called()
        self.upstream.modify_price.assert_not_called()
