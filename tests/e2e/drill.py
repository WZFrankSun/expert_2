"""端到端演练环境：真实服务进程 + 本机 Kafka + 随机 MySQL 测试库 + 模拟外部接口。

守护线程在服务以非 0 退出时重新拉起，与部署环境的服务管理器一致。
"""
import asyncio
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import threading
import time
from collections import Counter
from pathlib import Path
from uuid import uuid4

ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(ROOT), str(ROOT / "tests" / "support"), str(Path(__file__).resolve().parent)]

import requests
from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.admin import AIOKafkaAdminClient, NewTopic

from catalog import BadMessage, Item
from fault_proxy import FaultProxy
from mysql_env import create_test_database, drop_test_database, load_config
from simulators import API_KEY, NOTICE_TOKEN, RESULT_TOKEN, Simulator, World

BROKER = os.environ.get("E2E_KAFKA_BROKER", "127.0.0.1:39192")
MONITOR_TOKEN = "drill-monitor-token"
PARTITIONS = 3


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def max_in_second(stamps: list[float]) -> int:
    stamps, low, best = sorted(stamps), 0, 0
    for high, value in enumerate(stamps):
        while stamps[low] <= value - 1:
            low += 1
        best = max(best, high - low + 1)
    return best


class Service:
    """被测服务进程及其守护。"""

    def __init__(self, env: dict, log: Path):
        self.env, self.log = env, log
        self.exits, self.stopping, self.proc = [], False, None
        self._thread = threading.Thread(target=self._supervise, daemon=True)

    def _supervise(self):
        with self.log.open("ab") as out:
            while not self.stopping:
                self.proc = subprocess.Popen(
                    [sys.executable, "-B", "-m", "mcp_server"], cwd=ROOT, env=self.env, stdout=out, stderr=out,
                    creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if os.name == "nt" else 0)
                code = self.proc.wait()
                self.exits.append(code)
                if not self.stopping:
                    time.sleep(1)

    def start(self):
        self._thread.start()

    def kill(self):
        """强制结束，不给服务任何清理机会。"""
        self.proc.kill()
        self.proc.wait()

    def stop(self) -> None:
        self.stopping = True
        if self.proc and self.proc.poll() is None:
            self.proc.send_signal(signal.CTRL_BREAK_EVENT if os.name == "nt" else signal.SIGTERM)
            try:
                self.proc.wait(30)
            except subprocess.TimeoutExpired:
                self.proc.kill()
                raise AssertionError("service did not stop within 30 seconds") from None
        self._thread.join(10)


class Drill:
    def __init__(self, items: list[Item], bad: list[BadMessage] = (), *, through_proxy=False, extra_env=None, **world):
        if BROKER.split(":")[0] not in ("127.0.0.1", "localhost"):
            raise RuntimeError("The drill only runs against a local broker")
        self.items, self.bad = items, list(bad)
        self.world = World(items, **world)
        self.name = "e2e-" + uuid4().hex[:12]
        self.topic, self.dlq, self.group = self.name, self.name + "-dlq", self.name + "-group"
        self.through_proxy, self.extra_env = through_proxy, extra_env or {}
        self._cleanup = []
        self.published = 0

    # ---- 准备与清理 ----
    def __enter__(self):
        try:
            self.simulator = Simulator(self.world)
            self._cleanup.append(self.simulator.close)
            directory = tempfile.TemporaryDirectory(ignore_cleanup_errors=True)
            self._cleanup.append(directory.cleanup)
            self.root = Path(directory.name).resolve()
            config, self.database = load_config(), create_test_database()
            self._cleanup.append(lambda: drop_test_database(self.database))
            port = config.port
            if self.through_proxy:
                self.proxy = FaultProxy(config.host, config.port)
                self._cleanup.append(self.proxy.stop)
                port = self.proxy.port
            asyncio.run(self._create_topics())
            self._cleanup.append(lambda: asyncio.run(self._delete_topics()))
            volume = self.root / "volume"
            volume.mkdir(mode=0o700)
            (volume / ".volume-id").write_text(self.name, encoding="utf8")
            registration = self.root / "registration.json"
            registration.write_text(json.dumps(dict(source_id="drill", topic_instance_id="v1", topic=self.topic,
                                                    group_id=self.group, offsets={str(p): 0 for p in range(PARTITIONS)})))
            self.port = free_port()
            # 每个业务变量都显式给出：config.py 只用 .env 补缺失项，绝不能让真实刊登地址或凭证混入演练。
            self.env = {k: v for k, v in os.environ.items() if not k.startswith(
                ("SP_", "MCP_", "PRICING_", "WORKFLOW_", "KAFKA_", "NOTICE_", "RESULT_", "EXCEPTION_", "MONITORING_"))}
            self.env |= dict(
                SP_BASE_URL=self.simulator.url, SP_API_KEY=API_KEY,
                PRICING_MYSQL_HOST=config.host, PRICING_MYSQL_PORT=str(port), PRICING_MYSQL_USER=config.user,
                PRICING_MYSQL_PASSWORD=config.password, PRICING_MYSQL_DATABASE=self.database.name,
                PRICING_LOCAL_DIR=str(self.root / "local"), LOG_DIR=str(self.root / "logs"),
                WORKFLOW_STATE_DIR=str(volume), NOTICE_SPOOL_DIR=str(volume),
                NOTICE_VOLUME_ID=self.name, NOTICE_SOURCE_ID="drill",
                MCP_ENABLED="false", MCP_BIND_HOST="127.0.0.1", MCP_PORT=str(self.port), MCP_CLIENT_ID="drill",
                MCP_CLIENT_TOKEN="drill-client-token", MCP_READ_ENABLED="true", MCP_WRITE_ENABLED="true",
                MCP_ALLOWED_HOSTS=f"127.0.0.1:{self.port}", MCP_ALLOWED_ORIGINS=f"http://127.0.0.1:{self.port}",
                MCP_ALLOWED_SHOPS="H1-A1,H4-A1", MCP_ALLOWED_MARKETPLACES="DE,FR,IT,GB", WORKFLOW_ENABLED="true",
                RESULT_CALLBACK_ENABLED="true", RESULT_CALLBACK_URL=self.simulator.url + "/api/amazon/price/result",
                RESULT_CALLBACK_TOKEN=RESULT_TOKEN, RESULT_SUCCESS_CODE="0", RESULT_RETRY_CODES="50001",
                EXCEPTION_CALLBACK_ENABLED="true", EXCEPTION_CALLBACK_TOKEN=NOTICE_TOKEN, EXCEPTION_SUCCESS_CODE="0",
                EXCEPTION_CALLBACK_URL=self.simulator.url + "/api/amazon/price/exception",
                KAFKA_ENABLED="true", KAFKA_LOCAL_TEST="true", KAFKA_SECURITY_PROTOCOL="PLAINTEXT",
                KAFKA_BOOTSTRAP_SERVERS=BROKER, KAFKA_TOPIC=self.topic, KAFKA_DLQ_TOPIC=self.dlq,
                KAFKA_GROUP_ID=self.group, KAFKA_SOURCE_ID="drill", KAFKA_TOPIC_INSTANCE_ID="v1",
                KAFKA_REGISTRATION_FILE=str(registration), MONITORING_ENABLED="true", MONITORING_TOKEN=MONITOR_TOKEN,
                VERIFY_DELAYS="5,5,10,20", VERIFY_TIMEOUT_SECONDS="60",  # 默认窗口 15 分钟，演练缩短到 1 分钟
                PYTHONUTF8="1", **self.extra_env)
            assert self.env["SP_BASE_URL"].startswith("http://127.0.0.1:")
            self.migrate = subprocess.run([sys.executable, "-B", "-m", "db.migrate", "apply"], cwd=ROOT, env=self.env,
                                          capture_output=True, text=True, encoding="utf-8")
            if self.migrate.returncode:
                raise AssertionError(self.migrate.stderr)
            self.service = Service(self.env, self.root / "service.log")
            return self
        except BaseException:
            self._run_cleanup()
            raise

    def __exit__(self, kind, exc, trace):
        try:
            self.service.stop()
        finally:
            self.log = self.service.log.read_text(encoding="utf8", errors="replace") if self.service.log.exists() else ""
            self._run_cleanup()
        if kind is not None:
            print(f"[{self.name}] exits={self.service.exits} service log tail:\n{self.log[-3000:]}")

    def _run_cleanup(self):
        while self._cleanup:
            action = self._cleanup.pop()
            try:
                action()
            except Exception as error:  # noqa: BLE001  清理失败不掩盖演练结果，但要看得见
                print(f"[{self.name}] cleanup failed: {type(error).__name__}")

    async def _create_topics(self):
        admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
        await admin.start()
        try:
            await admin.create_topics([NewTopic(self.topic, PARTITIONS, 1), NewTopic(self.dlq, 1, 1)])
        finally:
            await admin.close()
        # 与正式部署相同：先逐分区写入签认的起始位置，再启动消费者。
        parts = [TopicPartition(self.topic, p) for p in range(PARTITIONS)]
        async with asyncio.timeout(30):
            while True:
                client = AIOKafkaConsumer(bootstrap_servers=BROKER, group_id=self.group, enable_auto_commit=False)
                client.assign(parts)
                try:
                    async with client:
                        await client.commit({tp: 0 for tp in parts})
                        break
                except Exception:  # noqa: BLE001  新 Topic 的元数据需要片刻才可用
                    await asyncio.sleep(0.5)

    async def _delete_topics(self):
        admin = AIOKafkaAdminClient(bootstrap_servers=BROKER)
        await admin.start()
        try:
            await admin.delete_topics([self.topic, self.dlq])
        finally:
            await admin.close()

    # ---- 驱动 ----
    def publish(self, items=None, bad=None) -> None:
        self.started = time.monotonic()

        async def send():
            async with AIOKafkaProducer(bootstrap_servers=BROKER, acks="all") as producer:
                for item in self.items if items is None else items:
                    key, value = item.message()
                    for _ in range(item.copies):
                        await producer.send(self.topic, value, key=key)
                        self.published += 1
                await producer.flush()
                for message in self.bad if bad is None else bad:
                    await producer.send(self.topic, message.raw, key=message.key)
                    self.published += 1
                await producer.flush()
        asyncio.run(send())

    def wait(self, predicate, seconds: float, what: str) -> float:
        started = time.monotonic()
        while time.monotonic() - started < seconds:
            if predicate():
                return time.monotonic() - started
            time.sleep(0.2)
        raise AssertionError(f"timed out after {seconds}s waiting for {what}: saved {len(self.world.saved)}"
                             f"/{len(self.items)} results, {len(self.world.posts)} posts, exits {self.service.exits}")

    def ready(self) -> bool:
        try:
            return requests.get(f"http://127.0.0.1:{self.port}/health/ready", timeout=2,
                                headers={"Authorization": "Bearer " + MONITOR_TOKEN}).json()["state"] == "HEALTHY"
        except (requests.RequestException, ValueError):
            return False

    def all_delivered(self) -> bool:
        return len(self.world.saved) >= len({i.request_id for i in self.items})

    def settled(self) -> bool:
        """回传、消费进度、数据库回执全部落定。"""
        rows = self.query("SELECT COUNT(*) FROM pricing_tasks WHERE delivery_status<>'DELIVERED' OR claim_token IS NOT NULL")
        return self.all_delivered() and rows[0][0] == 0 and self.kafka()["lag"] == 0

    def admin(self, *args) -> tuple[int, str]:
        done = subprocess.run([sys.executable, "-B", "-m", "mcp_server.admin", *args], cwd=ROOT, env=self.env,
                              capture_output=True, text=True, encoding="utf-8")
        return done.returncode, done.stdout + done.stderr

    def query(self, sql, args=None):
        with self.database.connect() as conn, conn.cursor() as cur:
            cur.execute(sql, args)
            return cur.fetchall()

    def kafka(self) -> dict:
        async def read():
            parts = [TopicPartition(self.topic, p) for p in range(PARTITIONS)]
            client = AIOKafkaConsumer(bootstrap_servers=BROKER, group_id=self.group, enable_auto_commit=False)
            client.assign(parts)
            async with client:
                saved = {tp.partition: await client.committed(tp) for tp in parts}
                end = {tp.partition: n for tp, n in (await client.end_offsets(parts)).items()}
            dead = TopicPartition(self.dlq, 0)
            client = AIOKafkaConsumer(bootstrap_servers=BROKER, enable_auto_commit=False, auto_offset_reset="earliest")
            client.assign([dead])
            async with client:
                count = (await client.end_offsets([dead]))[dead]
                letters = []
                while len(letters) < count:
                    letters.append(json.loads((await asyncio.wait_for(client.getone(dead), 10)).value))
            return dict(committed=saved, end=end, lag=sum(end[p] - (saved[p] or 0) for p in end), letters=letters)
        return asyncio.run(read())

    # ---- 核对 ----
    def report(self, *, restarts=False) -> dict:
        """逐条核对，problems 为空才算通过。restarts=True 时允许同一结果重复送达（内容必须一致）。"""
        world, problems = self.world, []
        kafka = self.kafka()
        posts = Counter((p["sku"], p["price"]) for p in world.posts)
        deliveries = Counter(r["request_id"] for r in world.results if not r["refused"])
        rows = {r[0]: r[1:] for r in self.query("""
            SELECT t.request_id, e.status, e.occupied, a.consumption, t.delivery_status, t.outcome
            FROM pricing_tasks t LEFT JOIN executions e USING (client_id, request_id)
            LEFT JOIN approval_executions a USING (client_id, request_id)""")}
        if set(rows) != {i.request_id for i in self.items}:
            problems.append(f"queued tasks differ from published tasks: {len(rows)} rows")
        for item in self.items:
            rid, count = item.request_id[:40], posts[item.sku, item.target]
            result = world.saved.get(item.request_id)
            if result is None:
                problems.append(f"{rid} ({item.name}): no result delivered")
                continue
            if item.request_id not in rows:
                continue  # 上面已报告任务清单不一致
            body = result["body"]
            status, occupied, consumption, delivery, saved = rows[item.request_id]
            outcome = json.loads(saved)  # 我方保存的结论，回传报文只把 status 换成两种对外取值
            if outcome is None:
                problems.append(f"{rid} ({item.name}): delivered without a stored outcome")
                continue
            final = outcome["status"]
            external = "SUCCESS" if final in ("CONFIRMED", "NO_CHANGE") else "FAILED"
            if body != {**outcome, "status": external}:
                problems.append(f"{rid} ({item.name}): delivered {body['status']}/{body['code']}, stored {final}/{outcome['code']}")
            # 进程中断时，只有改价请求没有到达刊登系统的任务才允许查不到结果，已到达的必须自动查到生效。
            lost = restarts and item.posts and not count and final == "UNKNOWN"
            if not lost and (final != item.status or (item.code and outcome["code"] != item.code)):
                problems.append(f"{rid} ({item.name}): {final}/{outcome['code']}, expected {item.status}/{item.code}")
            if count != item.posts and not lost:
                problems.append(f"{rid} ({item.name}): {count} price posts, expected {item.posts}")
            if final == "CONFIRMED" and (float(body["actual_price"]) != float(item.target)
                                         or body["actual_currency"] != body["currency"]):
                problems.append(f"{rid} ({item.name}): confirmed without a matching price")
            expected_deliveries = 2 if item.behavior.startswith("ack_") else 1
            if not restarts and deliveries[item.request_id] != expected_deliveries:
                problems.append(f"{rid} ({item.name}): delivered {deliveries[item.request_id]} times")
            if delivery != "DELIVERED":
                problems.append(f"{rid} ({item.name}): delivery_status {delivery}")
            # 超时未确认的任务自动释放商品，执行记录保留 SUBMITTED 或 UNKNOWN 供核对。
            if status not in ({"SUBMITTED", "UNKNOWN"} if final == "UNKNOWN" else {final}):
                problems.append(f"{rid} ({item.name}): execution {status}, outcome {final}")
            if occupied:
                problems.append(f"{rid} ({item.name}): product still occupied after {final}")
            if count and consumption == "AVAILABLE":
                problems.append(f"{rid} ({item.name}): approval reusable after a price post")
        extra = set(posts) - {(i.sku, i.target) for i in self.items}
        if extra:
            problems.append(f"unexpected price posts: {sorted(extra)[:5]}")
        for label, value in (("overlapping posts on one SKU", world.overlaps), ("conflicting results", world.conflicts),
                             ("protocol errors", world.errors)):
            if value:
                problems.append(f"{label}: {value[:5]}")
        if kafka["lag"] or sum(kafka["end"].values()) != self.published:
            problems.append(f"consumer lag {kafka['lag']}, end {kafka['end']}, published {self.published}")
        letters = Counter(letter["error_code"] for letter in kafka["letters"])
        expected = Counter(b.code for b in self.bad)
        if (set(letters) != set(expected)) if restarts else letters != expected:
            problems.append(f"dead letters {dict(letters)}, expected {dict(expected)}")
        noticed = {n.get("request_id") for n in world.notices if n.get("request_id")}
        if noticed != {b.request_id for b in self.bad if b.request_id}:
            problems.append(f"exception notices for {sorted(noticed)}")
        return dict(
            items=len(self.items), published=self.published, problems=problems, exits=list(self.service.exits),
            statuses=dict(Counter(r["body"]["status"] for r in world.saved.values())), posts=len(world.posts),
            failed_codes=dict(Counter(r["body"]["code"] for r in world.saved.values() if r["body"]["status"] == "FAILED")),
            repeated_deliveries=sum(n - 1 for n in deliveries.values() if n > 1),
            refused_deliveries=sum(r["refused"] for r in world.results), dead_letters=dict(letters),
            notices=len(world.notices), system_notices=sum(not n.get("request_id") for n in world.notices),
            submitted_by=round(max((p["done"] for p in world.posts), default=self.started) - self.started, 1),
            delivered_by=round(max((r["at"] for r in world.saved.values()), default=self.started) - self.started, 1),
            peak_get=max_in_second([g[0] for g in world.gets]), peak_post=max_in_second([p["at"] for p in world.posts]),
            peak_result=max_in_second([r["at"] for r in world.results]))
