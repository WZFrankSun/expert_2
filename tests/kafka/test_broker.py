"""Opt-in disposable Docker Desktop Kafka acceptance. Never read application credentials."""
import asyncio
import json
import logging
import os
import re
import subprocess
import sys
import tempfile
import unittest
from collections import Counter, defaultdict
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from dataclasses import replace
from pathlib import Path
from time import monotonic, sleep
from unittest.mock import Mock, patch
from uuid import uuid4

import pymysql
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "tests" / "support")]

from db_case import MySQLTestCase
from mysql_env import load_config
from mq.consumer import ConsumerLoop
from mq.contract import Source, event_id
from mq.events import EventStore
from mq.ingress import Ingress
from mq.kafka import KafkaDlq, KafkaTransport
from mq.settings import KafkaSettings
from pricing.db.pool import ConnectParams, make_pool
from pricing.service import ClientAccess, PricingService
from pricing.store import ExecutionStore
from pricing.workflow import PricingWorkflow

ENDPOINT = "127.0.0.1:39192"
CONTAINER = os.environ.get("P3_TEST_CONTAINER", "export2-p3-test-broker-1")  # 归属仍由标签、镜像和端口核对
IMAGE = "apache/kafka@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837"
PYTHON = "python@sha256:03d49e06b761277805c529646a538515c22d7b1e2240fc62b704b0e027a2ae2e"
DOCKER = ["docker", "--host", "npipe:////./pipe/dockerDesktopLinuxEngine"]
CLIENT = dict(bootstrap_servers=ENDPOINT, request_timeout_ms=10000)


def docker(*args, data=None, env=None):
    return subprocess.check_output([*DOCKER, *args], input=data, timeout=60,
                                   env={**os.environ, **(env or {})}).decode().strip()


def guard(env):
    prefix = env.get("P3_TEST_PREFIX", "")
    if (env.get("P3_DOCKER_TEST") != "1" or env.get("P3_TEST_ENDPOINT") != ENDPOINT
            or not re.fullmatch("p3-[0-9a-f]{16}", prefix)):
        raise RuntimeError("Explicit local test opt-in, endpoint and unique prefix required")
    info, = json.loads(docker("inspect", CONTAINER))
    if (info["Config"]["Labels"].get("p3.test.owner") != prefix
            or info["Config"]["Image"] != IMAGE
            or info["NetworkSettings"]["Ports"]["39192/tcp"] != [{"HostIp": "127.0.0.1", "HostPort": "39192"}]
            or info["State"]["Status"] != "running"):
        raise RuntimeError("Local broker identity mismatch")
    # Docker can reset the health check to starting after an unpause.
    for _ in range(40):
        if docker("inspect", "--format", "{{.State.Health.Status}}", info["Id"]) == "healthy":
            return prefix, info["Id"]
        sleep(1)
    raise RuntimeError("Broker did not regain healthy status")


async def wait_for(predicate, seconds=30):
    async with asyncio.timeout(seconds):
        while not predicate():
            await asyncio.sleep(.025)


class TracedTransport(KafkaTransport):
    def __init__(self, cfg, registered):
        super().__init__(cfg, registered_source=lambda tp: registered)
        self.windows = []
        self.calls = []
        self.fetches = []
        self.revoking = asyncio.Event()
        getmany = self.consumer.getmany

        async def measured(*parts, **kwargs):
            start = monotonic()
            batch = await getmany(*parts, **kwargs)
            self.fetches.append((start, tuple(tp.partition for tp in parts), sum(map(len, batch.values()))))
            return batch
        self.consumer.getmany = measured

    async def on_partitions_revoked(self, parts):
        if not parts:
            return
        self.revoking.set()
        start = monotonic()
        await super().on_partitions_revoked(parts)
        self.windows.append((start, monotonic()))
        self.revoking.clear()

    async def commit(self, tp, next_offset, epoch):
        self.calls.append((monotonic(), tp, next_offset, epoch, self.loop.owns(tp, epoch)))
        await super().commit(tp, next_offset, epoch)


class BrokerTests(MySQLTestCase, unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        prefix, self.container = await asyncio.to_thread(guard, os.environ)
        self.name = prefix + "-" + uuid4().hex[:12]
        self.cfg = KafkaSettings(Source("local", "first", self.name), self.name + "-group",
                                 self.name + "-dlq", CLIENT)
        self.parts = [TopicPartition(self.name, n) for n in range(3)]
        self.admin = AIOKafkaAdminClient(**CLIENT)
        await self.admin.start()
        self.addAsyncCleanup(self.admin.close)
        existing = await self.admin.list_topics()
        self.assertFalse({self.name, self.cfg.dlq}.intersection(existing))
        await self.create()
        self.producer = AIOKafkaProducer(**CLIENT, acks="all")
        await self.producer.start()
        self.addAsyncCleanup(self.producer.stop)
        self.root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.executor = self.enterContext(ThreadPoolExecutor(4))
        self.http = Mock()
        self.store = ExecutionStore(self.pool, self.local_dir)
        self.store.recover_on_start()
        access = ClientAccess("local", True, True, frozenset({"H4-A1"}), frozenset({"FR"}))
        self.workflow = PricingWorkflow(PricingService(self.http, self.store), access)
        self.ingress = Ingress(self.workflow, None, None, executor=self.executor)
        self.addCleanup(self.http.modify_price.assert_not_called)
        self.addCleanup(self.http.get_item.assert_not_called)

    async def create(self, recreate=False):
        topics = [NewTopic(self.name, 3, 1)]
        if not recreate:
            topics.append(NewTopic(self.cfg.dlq, 1, 1, topic_configs={
                "cleanup.policy": "delete", "retention.ms": "2592000000"}))
        await self.admin.create_topics(topics)
        async with asyncio.timeout(15):
            while not {t.name for t in topics}.issubset(await self.admin.list_topics()):
                await asyncio.sleep(.2)

    async def send(self, p, number, bad=False):
        sku = f"synthetic-{number}"
        data = dict(shop="H4-A1", marketplace="FR", seller_sku=sku, request_id=f"r-{number}",
                    new_price="42.99", approval_id=f"a-{number}", operator_id="test")
        return await self.producer.send_and_wait(self.name, json.dumps(data).encode(), partition=p,
                                                  key=None if bad else f"H4-A1|FR|{sku}".encode())

    async def initialize(self, starts=(0, 0, 0), group=None):
        # No subscribers in this one-time group. Never rewrite an existing position.
        client = AIOKafkaConsumer(**CLIENT, group_id=group or self.cfg.group,
                                  enable_auto_commit=False, auto_offset_reset="none")
        client.assign(self.parts)
        async with client:
            low = await client.beginning_offsets(self.parts)
            high = await client.end_offsets(self.parts)
            for tp, pos in zip(self.parts, starts, strict=True):
                if pos is None:
                    continue
                self.assertIsNone(await client.committed(tp))
                self.assertTrue(low[tp] <= pos <= high[tp])
                await client.commit({tp: pos})
                self.assertEqual(await client.committed(tp), pos)

    @asynccontextmanager
    async def running(self, handler=None, cfg=None, registered=None):
        cfg = cfg or self.cfg
        transport = TracedTransport(cfg, registered or cfg.source)
        loop = ConsumerLoop(transport, handler or self.ingress, probe=Mock())
        try:
            async with asyncio.timeout(90):
                await transport.start(loop)
                await wait_for(lambda: len(loop.states) == 3)
            task = asyncio.create_task(loop.run())
            try:
                yield transport, loop
            finally:
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
                await asyncio.gather(*tuple(loop._workers.values()))
        finally:
            await transport.stop()
        self.assertTrue(all(call[-1] for call in transport.calls))
        self.assertTrue(all(parts and count <= 1 for _, parts, count in transport.fetches))

    async def test_batch_and_restart(self):
        for p in (1, 2, 2):
            await self.send(p, -1)
        starts = [0, 1, 2]
        await self.initialize(starts)
        await self.send(0, 0)
        async with self.running() as (transport, loop):
            await wait_for(lambda: loop.states[self.parts[0]].confirmed == 1)
            self.assertIsNotNone(self.workflow.get("r-0"))
        starts[0] = 1
        distribution = [0] * 460 + [1, 2] * 20
        await asyncio.gather(*(self.send(p, i) for i, p in enumerate(distribution, 1)))
        seen, active, peaks = defaultdict(list), Counter(), Counter()
        gate = asyncio.Event()
        order = []

        async def handle(record):
            p = record.partition
            order.append(p)
            active[p] += 1
            peaks[p] = max(peaks[p], active[p])
            peaks["all"] = max(peaks["all"], sum(active.values()))
            seen[p].append(record.offset)
            try:
                if p == 0:
                    await gate.wait()
                return await self.ingress.handle(record)
            finally:
                active[p] -= 1

        handler = Mock(handle=handle)
        async with self.running(handler) as (transport, loop):
            try:
                await wait_for(lambda: active[0] and all(loop.states[self.parts[p]].confirmed > starts[p]
                                                         for p in (1, 2)))
            finally:
                gate.set()
            ends = [starts[p] + distribution.count(p) for p in range(3)]
            await wait_for(lambda: [loop.states[tp].confirmed for tp in self.parts] == ends, 120)
            for p, tp in enumerate(self.parts):
                saved, _, end = await transport.positions(tp)
                self.assertEqual((saved, end), (ends[p], ends[p]))
                self.assertEqual(seen[p], list(range(starts[p], ends[p])))
                self.assertEqual(peaks[p], 1)
            self.assertGreaterEqual(peaks["all"], 2)
            self.assertEqual(self.direct("SELECT COUNT(DISTINCT request_id), COUNT(*) FROM pricing_tasks"), ((501, 501),))
            times = [t for t, _, _ in transport.fetches]
            gap = max(b-a for a, b in zip(times, times[1:]))
            self.assertLess(gap, 300)
            self.assertEqual(sum(count for _, _, count in transport.fetches), 500)
            print("batch", ends, "lag=0", peaks, "first", order[:8], "max_poll_gap", gap, flush=True)

    async def rebalance(self, timeout):
        cfg = replace(self.cfg, group=self.name + ("-late" if timeout else "-normal"))
        await self.initialize(group=cfg.group)
        started, release = asyncio.Event(), asyncio.Event()
        entries = []

        async def hold(rec):
            entries.append(rec.offset)
            if len(entries) == 1:
                started.set()
                await release.wait()
            return await self.ingress.handle(rec)

        evidence = []
        log = logging.getLogger("aiokafka.consumer.group_coordinator")
        capture = logging.Handler()

        def collect(entry):
            if cfg.group in entry.args and ("Heartbeat:" in entry.msg or "heartbeat" in entry.msg.lower()
                                            or "Successfully synced" in entry.msg):
                evidence.append((monotonic(), entry.msg, entry.args, asyncio.current_task()))

        capture.emit = collect
        previous = log.level, log.propagate
        log.setLevel(logging.DEBUG)
        log.propagate = False
        log.addHandler(capture)
        try:
            async with self.running(Mock(handle=hold), cfg) as (transport, loop):
                await asyncio.wait_for(started.wait(), 10)
                epoch = loop.states[self.parts[0]].epoch
                probe = AIOKafkaConsumer(self.name, **CLIENT, group_id=cfg.group,
                                         enable_auto_commit=False, auto_offset_reset="none")
                joining = asyncio.create_task(probe.start())
                try:
                    await asyncio.wait_for(transport.revoking.wait(), 15)
                    if not timeout:
                        await asyncio.sleep(7)
                        release.set()
                    await wait_for(lambda: transport.windows, 13)
                    start, end = transport.windows[0]
                    await asyncio.wait_for(joining, 15)
                    await wait_for(lambda: loop.states and all(s.epoch != epoch for s in loop.states.values()))
                    saved = await probe.committed(self.parts[0])
                    self.assertEqual(saved, 0 if timeout else 1)
                    release.set()
                    await wait_for(lambda: not loop._workers)
                    sends = [(args[1], task) for t, msg, args, task in evidence
                             if start < t < end and msg.startswith("Heartbeat:")]
                    replies = [t for t, msg, _, task in evidence if start < t < end
                               and any(task is s[1] for s in sends) and
                               ("because it is rebalancing" in msg or "successful heartbeat" in msg)]
                    generations = {args[1] for _, msg, args, _ in evidence if "Successfully synced" in msg}
                    old = [t for t, tp, _, gen, _ in transport.calls if tp == self.parts[0] and gen == epoch]
                    print("rebalance", timeout, "generations", generations, "heartbeat replies", len(replies),
                          "drain", round(end-start, 3), "budget", loop.drain_timeout,
                          "old calls", len(old), "saved", saved, flush=True)
                    self.assertEqual(len(generations), 2)
                    self.assertEqual(len(transport.windows), 1)
                    self.assertGreaterEqual(len(replies), 2)
                    self.assertTrue((9.9 if timeout else 6) < end-start < 10.8)
                    self.assertEqual(len(old), 0 if timeout else 1)
                    self.assertTrue(all(t < end for t in old))
                finally:
                    release.set()
                    await probe.stop()
                await wait_for(lambda: len(loop.states) == 3 and loop.states[self.parts[0]].confirmed == 1)
                self.assertEqual(entries, [0, 0] if timeout else [0])
        finally:
            log.removeHandler(capture)
            log.setLevel(previous[0])
            log.propagate = previous[1]

    async def test_real_rebalance_and_recreation(self):
        await self.send(0, 1)
        await self.rebalance(False)
        await self.rebalance(True)

        old = await self.topic_id()
        await self.initialize()
        delivered = []

        async def collect(rec):
            delivered.append(rec)
            return await self.ingress.handle(rec)

        async with self.running(Mock(handle=collect)) as (transport, loop):
            await wait_for(lambda: loop.states[self.parts[0]].confirmed == 1)
        await self.admin.delete_topics([self.name])
        async with asyncio.timeout(30):
            while self.name in await self.admin.list_topics():
                await asyncio.sleep(.2)
        await self.create(recreate=True)
        self.assertNotEqual(old, await self.topic_id())
        fresh = replace(self.cfg, source=replace(self.cfg.source, topic_instance_id="second"),
                        group=self.name + "-second")
        # Registration is an independent administrative input, not a broker ID lookup.
        async with self.running(registered=fresh.source) as (_, loop):
            await wait_for(lambda: len(loop.states) == 3 and all(s.phase == "MANUAL" for s in loop.states.values()))
            self.assertEqual(len(loop.states), 3)
        await self.initialize(group=fresh.group)
        async with AIOKafkaProducer(**CLIENT) as producer:
            actual = await producer.send_and_wait(self.name, delivered[0].value,
                                                  key=delivered[0].key, partition=0)
            self.assertEqual(actual.offset, 0)
        async with self.running(Mock(handle=collect), cfg=fresh) as (transport, loop):
            await wait_for(lambda: loop.states[self.parts[0]].confirmed == 1)
        self.assertEqual(len(delivered), 2)
        item, new_item = delivered
        self.assertEqual(replace(item, source=fresh.source, timestamp_ms=new_item.timestamp_ms), new_item)
        self.assertNotEqual(event_id(item), event_id(new_item))
        sources = (self.cfg.source, fresh.source, replace(fresh.source, source_id="other"))
        self.assertEqual(len({event_id(replace(item, source=source)) for source in sources}), 3)

    async def topic_id(self):
        output = await asyncio.to_thread(docker, "exec", self.container, "/opt/kafka/bin/kafka-topics.sh",
                                         "--bootstrap-server", ENDPOINT, "--describe", "--topic", self.name)
        return re.search(r"TopicId:\s+(\S+)", output)[1]

    async def test_invalid_positions(self):
        await self.initialize((0, None, None))
        async with AIOKafkaConsumer(**CLIENT, group_id=self.cfg.group, enable_auto_commit=False) as c:
            c.assign(self.parts)
            # Intentional out-of-range fault for this disposable group only.
            await c.commit({self.parts[2]: 10})
        await self.send(0, 3)
        async with self.running() as (transport, loop):
            await wait_for(lambda: loop.states[self.parts[0]].confirmed == 1)
            for tp, expected in zip(self.parts[1:], [None, 10]):
                self.assertEqual(loop.states[tp].phase, "MANUAL")
                self.assertEqual((await transport.positions(tp))[0], expected)
            self.assertEqual(len(transport.calls), 1)

    async def test_process_interruption(self):
        await self.initialize()
        await self.send(0, 7)
        # The child has its own serving lease. Simulate process loss after enqueue.
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-B", str(Path(__file__).resolve()), "--child", self.name, self._db.name, str(self.root),
            env=dict(os.environ, PYTHONPATH=str(Path.cwd())))
        try:
            self.assertEqual(await asyncio.wait_for(proc.wait(), 40), 73)
        finally:
            if proc.returncode is None:
                proc.kill()
                await proc.wait()
        self.assertEqual(self.direct("SELECT COUNT(*) FROM pricing_tasks"), ((1,),))
        self.store.recover_on_start()
        replay = []

        async def handle(rec):
            replay.append(await self.ingress.handle(rec))
            return replay[-1]

        async with self.running(Mock(handle=handle)) as (transport, loop):
            await wait_for(lambda: loop.states[self.parts[0]].confirmed == 1)
            self.assertEqual(replay, ["DUPLICATE"])
            self.assertEqual((await transport.positions(self.parts[0]))[0], 1)
        self.assertEqual(self.direct("SELECT COUNT(*) FROM pricing_tasks"), ((1,),))

    async def test_dlq_and_recreated_spool(self):
        await self.initialize()
        await self.send(0, 1, bad=True)
        await self.send(1, 2)
        failed = KafkaDlq(self.cfg, max_bytes=64000, timeout=2)
        await failed.start()
        await failed.stop()
        events = Mock()
        async with self.running(Ingress(self.workflow, failed, events, executor=self.executor)) as (t, loop):
            await wait_for(lambda: loop.states[self.parts[1]].confirmed == 1
                           and loop.states[self.parts[0]].phase == "BACKOFF")
            self.assertEqual((await t.positions(self.parts[0]))[0], 0)
            events.persist.assert_not_called()

        volume = self.name + "-spool"
        self.assertNotIn(volume, docker("volume", "ls", "-q").splitlines())
        docker("volume", "create", "--label", "p3.test.owner=" + self.name, volume)
        self.addCleanup(self.remove_volume, volume)
        await asyncio.to_thread(app, volume, "init")
        self.assertEqual(await asyncio.to_thread(app, volume, "missing"), "UNAVAILABLE")
        receipts = []

        def save(event):
            receipt = app(volume, "save", event)
            receipts.append(receipt)
            return receipt

        from types import SimpleNamespace
        store = EventStore(save, event_factory=SimpleNamespace, executor=self.executor)
        dlq = KafkaDlq(self.cfg, max_bytes=64000)
        await dlq.start()
        try:
            async with self.running(Ingress(self.workflow, dlq, store, executor=self.executor)) as (t, loop):
                await wait_for(lambda: loop.states[self.parts[0]].confirmed == 1)
                self.assertEqual(receipts, ["SPOOLED"])
                self.assertEqual((await t.positions(self.parts[0]))[0], 1)
        finally:
            await dlq.stop()
        async with AIOKafkaConsumer(**CLIENT, group_id=None, enable_auto_commit=False) as reader:
            tp = TopicPartition(self.cfg.dlq, 0)
            reader.assign([tp])
            reader.seek(tp, 0)
            msg = await asyncio.wait_for(reader.getone(tp), 10)
            self.assertEqual(msg.key.decode(), json.loads(msg.value)["event_id"])
            self.assertEqual((await reader.end_offsets([tp]))[tp], 1)
        self.assertEqual(await asyncio.to_thread(app, volume, "recover", None, self._db.name), "1 0 1")
        self.assertEqual(await asyncio.to_thread(app, volume, "recover", None, self._db.name), "0 0 1")
        self.assertIsNone(self.workflow.get("r-1"))
        self.assertIsNotNone(self.workflow.get("r-2"))

    def remove_volume(self, volume):
        meta, = json.loads(docker("volume", "inspect", volume))
        self.assertEqual(meta["Labels"]["p3.test.owner"], self.name)
        docker("volume", "rm", volume)

    async def test_broker_outage(self):
        await self.initialize()
        await self.send(0, 8)
        entered, release = asyncio.Event(), asyncio.Event()
        seen = []

        async def hold(rec):
            seen.append(rec.offset)
            result = await self.ingress.handle(rec)
            entered.set()
            await release.wait()
            return result

        async with self.running(Mock(handle=hold)) as (t, loop):
            await asyncio.wait_for(entered.wait(), 10)
            try:
                await asyncio.to_thread(docker, "pause", self.container)
                release.set()
                await wait_for(lambda: loop.states[self.parts[0]].phase == "BACKOFF", 8)
            finally:
                await asyncio.to_thread(docker, "unpause", self.container)
            await wait_for(lambda: loop.states[self.parts[0]].confirmed == 1)
            self.assertEqual((await t.positions(self.parts[0]))[0], 1)
            self.assertEqual(seen, [0])


class GuardTests(unittest.TestCase):
    """Offline: refusal must happen before any Kafka connection."""
    PREFIX = "p3-0123456789abcdef"
    OK = {"P3_DOCKER_TEST": "1", "P3_TEST_ENDPOINT": ENDPOINT, "P3_TEST_PREFIX": PREFIX}

    def inspect(self, labels=None, image=IMAGE, host="127.0.0.1", status="running"):
        return json.dumps([{"Id": "c1", "Config": {"Labels": labels or {"p3.test.owner": self.PREFIX},
                                                   "Image": image},
                            "NetworkSettings": {"Ports": {"39192/tcp": [{"HostIp": host, "HostPort": "39192"}]}},
                            "State": {"Status": status}}])

    def test_rejects_without_opt_in_endpoint_or_prefix(self):
        cases = [{}, {**self.OK, "P3_DOCKER_TEST": "0"}, {**self.OK, "P3_TEST_ENDPOINT": "10.0.0.5:9092"},
                 {**self.OK, "P3_TEST_ENDPOINT": "localhost:39192"}, {**self.OK, "P3_TEST_PREFIX": ""},
                 {**self.OK, "P3_TEST_PREFIX": "prod-0123456789abcdef"}]
        for env in cases:
            with self.subTest(env=env), patch(__name__ + ".docker") as call:
                with self.assertRaisesRegex(RuntimeError, "opt-in"):
                    guard(env)
                call.assert_not_called()

    def test_rejects_foreign_or_exposed_broker(self):
        for reply in (self.inspect(labels={"p3.test.owner": "p3-ffffffffffffffff"}),
                      self.inspect(image="apache/kafka:latest"), self.inspect(host="0.0.0.0"),
                      self.inspect(status="exited")):
            with self.subTest(reply=reply), patch(__name__ + ".docker", return_value=reply):
                with self.assertRaisesRegex(RuntimeError, "identity"):
                    guard(self.OK)

    def test_accepts_only_matching_healthy_broker(self):
        with patch(__name__ + ".docker", side_effect=[self.inspect(), "healthy"]):
            self.assertEqual(guard(self.OK), (self.PREFIX, "c1"))


def app(volume, mode, event=None, database=None):
    """在一次性容器里运行当前的通知模块。没有 database 时容器断网，数据库是真的连不上。"""
    names = ("notice_store", "notices", "notice_spool", "durable", "db/__init__", "db/errors", "db/pool", "db/tx")
    modules = {name: (ROOT / "pricing" / (name + ".py")).read_text(encoding="utf8") for name in names}
    program = f"modules={modules!r}\nmode={mode!r}\nvolume={volume!r}\nfields={vars(event) if event else None!r}\n"
    program += """
import os
from pathlib import Path
package = Path("pricing")
(package / "db").mkdir(parents=True)
for name, code in modules.items():
    (package / (name + ".py")).write_text(code, encoding="utf8")
from pricing.db.pool import ConnectParams, make_pool
from pricing.notice_store import NoticeStore
from pricing.notices import NoticeIngress, NoticeEvent
root = Path("/data")
if mode == "init":
    root.chmod(0o700)
    (root / ".volume-id").write_text(volume)
else:
    pool = make_pool(ConnectParams("127.0.0.1", 3306, os.environ.get("P3_MYSQL_USER", ""),
                                   os.environ.get("P3_MYSQL_PASSWORD", ""), os.environ.get("P3_MYSQL_DATABASE", "")), 1)
    inbox = NoticeIngress(NoticeStore(pool), root, volume)
    if mode == "missing":
        try:
            inbox.files.check()
        except OSError:
            print("UNAVAILABLE")
    elif mode == "save":
        print(inbox.save(NoticeEvent(**fields)))
    else:
        print(inbox.reconcile("local"), inbox.reconcile("local"), inbox.store.backlog("local")["PENDING"])
"""
    mount = [] if mode == "missing" else ["--mount", f"type=volume,source={volume},target=/data"]
    network, env = "none", {}
    if database is not None:
        config = load_config()
        network = "container:" + docker("ps", "-q", "--filter", f"publish={config.port}")
        env = dict(P3_MYSQL_USER=config.user, P3_MYSQL_PASSWORD=config.password, P3_MYSQL_DATABASE=database)
    return docker("run", "--rm", "-i", "--network", network, "--pull", "never", "-e", "PYTHONPATH=/opt/lib",
                  *(arg for name in env for arg in ("-e", name)),  # 只传变量名，取值不出现在命令行
                  "--mount", f"type=bind,source={Path(pymysql.__file__).parent},target=/opt/lib/pymysql,readonly",
                  "--workdir", "/tmp", *mount, PYTHON, "python", "-B", "-", data=program.encode(), env=env)


async def child(name, database, root):
    prefix, _ = guard(os.environ)
    if (not re.fullmatch(prefix + "-[0-9a-f]{12}", name) or not re.fullmatch("pricing_test_[0-9a-f]{16}", database)
            or root.resolve().parent != Path(tempfile.gettempdir()).resolve()):
        raise RuntimeError("Unexpected group")
    cfg = KafkaSettings(Source("local", "first", name), name + "-group", name + "-dlq", CLIENT)
    config = load_config()
    store = ExecutionStore(make_pool(ConnectParams(config.host, config.port, config.user, config.password, database), 2),
                           root / "child")
    with ThreadPoolExecutor(1) as pool:
        store.recover_on_start()
        access = ClientAccess("local", True, True, frozenset({"H4-A1"}), frozenset({"FR"}))
        workflow = PricingWorkflow(PricingService(Mock(), store), access)
        transport = TracedTransport(cfg, cfg.source)

        async def crash(*args):
            os._exit(73)

        transport.commit = crash
        loop = ConsumerLoop(transport, Ingress(workflow, None, None, executor=pool), probe=Mock())
        await transport.start(loop)
        await loop.run()


if __name__ == "__main__" and sys.argv[1:2] == ["--child"]:
    asyncio.run(child(sys.argv[2], sys.argv[3], Path(sys.argv[4])))
