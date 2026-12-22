"""Offline T11 fixtures. No broker, listing endpoint or real HTTP receiver.

Joint profile: P3 3c27535, P1 pricing and sp_http 8fd4b87, notification
modules and result_http 6e4729f. Use a disposable export with the P3 admin.
The two P1 CLI variants are exercised in their own baseline suites.
"""
import asyncio
import json
from inspect import signature
import pymysql
from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack, closing
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any
from unittest.mock import Mock, patch

import requests

from integrations.result_http import DeliveryAttempt, ResultHttpClient
from mq.consumer import ConsumerLoop
from mq.contract import Record, Source
from mq.events import EventStore
from mq.ingress import Dlq, Ingress
from mq.partitions import DatabaseUnavailable, FairPoll
from pricing.contract import PricingTask
from pricing.service import ClientAccess, PricingService
from pricing.store import ExecutionStore
from pricing.workflow import PricingWorkflow, WorkflowPolicy
from pricing.db.tx import tx
from test_update import quote

TP = ("prices", 0)
SOURCE = Source("dev", "one", TP[0])
TASK = PricingTask(request_id="r", shop="H4-A1", marketplace="FR", seller_sku="DEMO-SKU",
                   approval_id="approval", operator_id="operator", new_price="42.99")
ACCESS = ClientAccess("offline", True, True, frozenset({"H4-A1"}), frozenset({"FR", "GB"}))
NORMAL = {"rollback", "db_unavailable", "commit_timeout", "ack_lost"}
SPOOL = {"disk_full", "permission", "incomplete", "corrupt", "spooled", "transfer", "conflict"}


@dataclass
class Env:
    """一个测试库的连接池加本地状态目录，取代原来的 SQLite 文件路径。"""
    pool: Any
    local_dir: Path

    @property
    def path(self) -> Path:  # 本地状态锚点（故障日志、回查互斥），不是数据库文件
        return self.local_dir / "pricing.state"


@dataclass
class Trace:
    events: list = field(default_factory=list)
    results: list = field(default_factory=list)
    dlq: list = field(default_factory=list)
    notifications: list = field(default_factory=list)
    inbox: dict = field(default_factory=dict)
    offset: int = 0
    tasks: int = 0
    checkpoint: tuple = ()
    amazon_posts: int = 0
    notice_states: list = field(default_factory=list)
    now: float = 100


def record(valid=True, **changes):
    data = asdict(TASK) | changes
    value = json.dumps({k: v for k, v in data.items() if v is not None}).encode()
    return Record(SOURCE, 0, 0, b"H4-A1|FR|DEMO-SKU" if valid else None, value, 100000)


def service_at(env, trace, upstream):
    def receive(url, **kwargs):
        trace.results.append(kwargs["json"]["status"])
        response = requests.Response()
        response.status_code = 204
        response._content_consumed = True
        return response

    http = Mock(spec=requests.Session)
    http.post.side_effect = receive
    # Submission timing was introduced in P1 #10, independently of P3.
    options = {"clock": lambda: trace.now} if "clock" in signature(PricingService).parameters else {}
    service = PricingService(upstream, ExecutionStore(env.pool, env.local_dir), **options)
    return PricingWorkflow(service, ACCESS, ResultHttpClient("https://results.invalid", session=http),
                           policy=WorkflowPolicy(verification_delays=(2, 5, 10)), clock=lambda: trace.now)


class Broker(FairPoll):
    def __init__(self, trace, message, fault):
        super().__init__()
        self.trace = trace
        self.message = message
        self.fault = fault

    async def fetch(self, parts, timeout_ms):
        if not self.trace.offset and TP in parts:
            return self.message

    async def commit(self, tp, next_offset, epoch):
        if tp != TP or next_offset != 1:
            raise AssertionError("Unexpected commit")
        t = self.trace
        t.events.append("commit")
        if self.fault in {"commit_timeout", "notice_saved", "spooled", "conflict"}:
            t.events.append(self.fault)
            raise TimeoutError()
        t.offset = next_offset
        if self.fault == "ack_lost":
            t.events.append(self.fault)
            raise TimeoutError()


def notices_at(env, trace):
    from pricing.notice_store import NoticeStore
    from pricing.notices import NoticeIngress

    root = env.local_dir / "spool"
    if not root.exists():
        root.mkdir(mode=0o700)
        (root / ".volume-id").write_text("test")
    return NoticeIngress(NoticeStore(env.pool, clock=lambda: trace.now), root, "test")


def _inject_spool(stack, notices, fault, trace):
    from pricing.notices import SaveReceipt

    def unavailable(event):
        trace.events.append("db_unavailable")
        return SaveReceipt.UNAVAILABLE

    stack.enter_context(patch.object(notices.store, "insert", side_effect=unavailable))
    files = notices.files
    publish = files.publish

    def write(key, body):
        if key.endswith(".pending"):
            trace.events.append(fault)
            if fault == "permission":
                raise PermissionError()
            if fault == "disk_full":
                raise OSError(28, "disk full")
            if fault == "incomplete":
                (files.root / "partial.tmp").write_bytes(body[:8])
                raise OSError()
            if fault == "corrupt":
                publish(key, body[:-1])
                raise OSError()
        publish(key, body)

    stack.enter_context(patch.object(files, "publish", side_effect=write))


async def deliver(workflow, pool, trace, fault, valid, notices):
    message = record(valid, request_id="other" if fault == "changed" else "r")
    broker = Broker(trace, message, fault)

    async def send(key, payload):
        if fault == "no_ack":
            trace.events.append(fault)
            raise TimeoutError()
        trace.dlq.append(key.decode())
        trace.events.append("ack")

    def save(event):
        if fault == "before_event":
            trace.events.append(fault)
            raise TimeoutError()
        result = notices.save(event)
        trace.events.append(str(result))
        return result

    factory = dict
    if notices is not None:
        from pricing.notices import NoticeEvent
        factory = NoticeEvent
    events = EventStore(save, event_factory=factory, executor=pool)
    ingress = Ingress(workflow, Dlq(send, max_bytes=8192), events, executor=pool)
    loop = ConsumerLoop(broker, ingress, probe=Mock(), clock=lambda: trace.now)
    await loop.assigned({TP})
    enqueue = workflow.enqueue

    def put(task):
        if fault == "db_unavailable":
            trace.events.append(fault)
            raise DatabaseUnavailable()
        state = enqueue(task)
        trace.events.append("durable")
        return state

    with ExitStack() as stack:
        stack.enter_context(patch.object(workflow, "enqueue", side_effect=put))
        if fault == "rollback":
            def abort(*args, **kwargs):
                trace.events.append(fault)
                raise pymysql.err.OperationalError()
            stack.enter_context(patch.object(workflow.store, "event", side_effect=abort))
        if fault in SPOOL:
            _inject_spool(stack, notices, fault, trace)
        await loop.step()
        await asyncio.gather(*tuple(loop._workers.values()))
        trace.events.append(loop.states[TP].phase)
        await loop.revoked({TP})


def count_tasks(env):
    with tx(env.pool) as db:
        return db.execute("SELECT COUNT(*) FROM pricing_tasks").fetchone()[0]


def _send_notice(notices, trace, fault):
    from pricing.notice_delivery import NoticeWorker

    def accept(payload):
        trace.notifications.append(payload)
        identity = json.loads(payload)['event_id']
        trace.inbox.setdefault(identity, payload)
        return DeliveryAttempt(True, False)

    worker = NoticeWorker(notices.store, "dev", Mock(send=accept))
    if fault == "received":
        # Lose the local receipt after the receiver has durably accepted the event.
        with patch.object(notices.store, "finish", side_effect=pymysql.err.OperationalError()):
            worker.run_once(trace.now)
        trace.events.append("received")
        # A fresh process has no active in-memory leases.
        for token in worker.pending:
            notices.store.active.discard(token)
    else:
        worker.run_once(trace.now)


def run_case(fault: str, env: Env) -> Trace:
    trace = Trace()
    upstream = Mock()
    upstream.get_item.return_value = quote("49.99")
    upstream.modify_price.return_value = {"status": "ACCEPTED", "submissionId": "s1"}
    valid = fault in NORMAL
    for attempt in range(2):
        workflow = service_at(env, trace, upstream)
        notices = None if valid else notices_at(env, trace)
        current = fault if not attempt else ("changed" if fault == "conflict" else "")
        with ThreadPoolExecutor(2) as pool:
            workflow.service.store.recover_on_start()
            trace.events.append("recover")
            asyncio.run(deliver(workflow, pool, trace, current, valid, notices))
            trace.tasks = count_tasks(env)
            if not attempt:
                trace.checkpoint = (trace.offset, trace.tasks)
            if valid and attempt:
                workflow.run_once()
                upstream.get_item.return_value = quote("42.99")
                trace.now += 2
                workflow.run_once()
                workflow.run_once()
            if notices is not None:
                if fault == "transfer" and not attempt:
                    with patch.object(notices.files, "complete", side_effect=OSError()):
                        notices.reconcile("dev")
                elif attempt:
                    notices.reconcile("dev")
                    notices.reconcile("dev")
                if fault == "received" or attempt or fault in ("transfer", "notice_saved"):
                    _send_notice(notices, trace, current)
                trace.notice_states.append(notices.store.backlog("dev"))
                if list(notices.files.root.glob("*.pending")):
                    trace.events.append("pending")
                else:
                    trace.events.append("clear")
        trace.now += 40
    trace.amazon_posts = upstream.modify_price.call_count
    return trace
