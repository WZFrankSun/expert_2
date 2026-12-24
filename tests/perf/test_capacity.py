"""存储层容量测试：真实 MySQL、真实调度器，外部接口用进程内替身且立即返回，并放宽外部限速。

只衡量数据库与调度本身，不代表端到端速度（端到端受 POST 2 次/秒限制，见 tests/pricing/test_load.py）。
环境变量：PERF_TASKS（默认 2000）、PERF_HISTORY（历史倍数，默认 25）、PERF_REPORT_DIR（保存 JSON）、
PERF_STABILITY_MINUTES（设置后才运行稳定性测试）、PERF_STABILITY_RATE（每秒入队条数，默认 3，须低于处理能力）。
"""
import json
import os
import sys
import threading
import time
import unittest
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

sys.path[:0] = [str(Path(__file__).resolve().parents[1] / "support"), str(Path(__file__).resolve().parent)]

import anyio  # noqa: E402
import requests  # noqa: E402

from db_case import MySQLTestCase  # noqa: E402  先导入：把项目根目录加入路径
from probe import MeasuredPool, Metrics, resident_mb, summary  # noqa: E402
from integrations.result_http import ResultHttpClient  # noqa: E402
from pricing.db.errors import DB_ERRORS  # noqa: E402
from pricing.db.tx import tx  # noqa: E402
from pricing.service import ClientAccess, PricingService  # noqa: E402
from pricing.workflow import PricingWorkflow, WorkflowPolicy  # noqa: E402
from pricing.workflow_store import PricingTask, WorkflowStore  # noqa: E402

COUNT = int(os.environ.get("PERF_TASKS", "2000"))
HISTORY = int(os.environ.get("PERF_HISTORY", "25"))
START, SHOP, MARKET = "49.99", "H4-A1", "FR"
ACCESS = ClientAccess("perf", True, True, frozenset({SHOP}), frozenset({MARKET}))


class Listing:
    """立即返回的刊登替身。每个商品各自保存现价，并核对同一商品没有两次改价同时在途。"""

    def __init__(self):
        self.lock, self.price, self.posts = threading.Lock(), {}, []

    def get_item(self, target, *, timeout=None):
        with self.lock:
            price = self.price.get(target.seller_sku, START)
        return {"attributes": {"purchasable_offer": [
            {"currency": "EUR", "our_price": [{"schedule": [{"value_with_tax": price}]}]}]}, "issues": []}

    def modify_price(self, target, new_price):
        with self.lock:
            self.price[target.seller_sku] = str(new_price)
            self.posts.append((target.seller_sku, str(new_price)))
        return {"status": "ACCEPTED", "submissionId": f"SIM-{len(self.posts)}"}


class Receiver:
    def __init__(self):
        self.lock, self.results = threading.Lock(), []

    def post(self, url, *, json, **kwargs):
        with self.lock:
            self.results.append((json["request_id"], json["status"]))
        reply = requests.Response()
        reply.status_code = 204
        reply._content_consumed = True
        return reply


def distinct(count, prefix="T"):
    return [task(f"{prefix}-{i:05}", f"{prefix}-SKU-{i:05}", "42.99") for i in range(count)]


def contended(count, prefix="H"):
    """一半任务各自独立，另一半集中在少量商品上，每个热门商品连续排 5 条不同目标价。"""
    tasks = distinct(count - count // 2, prefix)
    return tasks + [task(f"{prefix}-HOT-{i:05}", f"{prefix}-HOT-SKU-{i // 5:05}", f"{30 + i % 5}.99")
                    for i in range(count // 2)]


def task(request_id, sku, price):
    return PricingTask(request_id=request_id, shop=SHOP, seller_sku=sku, marketplace=MARKET,
                       approval_id=f"A-{request_id}", operator_id="perf", new_price=price)


class PerfCase(MySQLTestCase):
    def setUp(self):
        super().setUp()
        self.metrics = Metrics()

    def build(self, concurrency):
        self.pool = MeasuredPool(self.params(), max(20, concurrency * 3), self.metrics)  # 与服务的连接池规则一致
        self.addCleanup(self.pool.close)
        self.listing, self.receiver = Listing(), Receiver()
        service = PricingService(self.listing, self.execution_store())
        service.store.recover_on_start()
        client = ResultHttpClient("http://receiver.invalid/results", session=self.receiver)
        policy = WorkflowPolicy(concurrency=concurrency, get_rps=100000, post_rps=100000, result_rps=100000,
                                verification_delays=(0.0, 1.0, 2.0))
        return PricingWorkflow(service, ACCESS, client, policy=policy)

    def enqueue_all(self, workflow, tasks, threads=8):
        """与 Kafka 入口一样由多个线程并发入队，返回每秒条数。"""
        started = time.perf_counter()
        with ThreadPoolExecutor(threads) as pool:
            states = list(pool.map(workflow.enqueue, tasks))
        return round(len(tasks) / (time.perf_counter() - started), 1), states

    def finish(self, workflow, count, timeout=600):
        """运行真实常驻循环直到全部回传，返回耗时。"""
        async def main():
            async with anyio.create_task_group() as group:
                group.start_soon(workflow.run)
                deadline = time.monotonic() + timeout
                while len(self.receiver.results) < count and time.monotonic() < deadline:
                    await anyio.sleep(0.05)
                await anyio.sleep(0.5)  # 若存在重复回传，留出时间让它出现
                group.cancel_scope.cancel()
        started = time.perf_counter()
        anyio.run(main)
        return round(time.perf_counter() - started - 0.5, 1)

    def problems(self, tasks) -> list[str]:
        """数据正确性：丢失、重复改价、审批重复消费、商品互斥、残留领取与占用、状态覆盖。"""
        found, count = [], len(tasks)
        one = lambda sql: self.direct(sql)[0][0]  # noqa: E731
        ids = tuple(t.request_id for t in tasks)
        results = Counter(rid for rid, _ in self.receiver.results)
        found += [f"lost {rid}" for rid in ids if rid not in results][:5]
        found += [f"delivered {n} times {rid}" for rid, n in results.items() if n > 1][:5]
        found += [f"status {status} {rid}" for rid, status in self.receiver.results if status != "CONFIRMED"][:5]
        expected = Counter((t.seller_sku, t.new_price) for t in tasks)
        if Counter(self.listing.posts) != expected:
            found.append(f"posts {len(self.listing.posts)} != {count}")
        scope = "client_id='perf' AND request_id NOT LIKE '%~h%'"
        for name, sql, want in (
            ("executions", f"SELECT COUNT(*) FROM executions WHERE {scope} AND status='CONFIRMED' AND occupied=0", count),
            ("tasks", f"SELECT COUNT(*) FROM pricing_tasks WHERE {scope} AND delivery_status='DELIVERED'", count),
            ("claims", "SELECT COUNT(*) FROM pricing_tasks WHERE claim_token IS NOT NULL", 0),
            ("approvals", f"SELECT COUNT(*) FROM approval_executions WHERE {scope} AND consumption='CONSUMED' AND pending=0",
             count),
            ("submitting", f"SELECT COUNT(*) FROM execution_events WHERE {scope} AND status='SUBMITTING'", count),
            # 终态之后不得再出现其他状态。
            ("overwritten", "SELECT COUNT(*) FROM execution_events a JOIN execution_events b USING (client_id, request_id) "
                            "WHERE a.status='CONFIRMED' AND b.id>a.id AND b.status<>'CONFIRMED'", 0),
        ):
            if (value := one(sql)) != want:
                found.append(f"{name} {value} != {want}")
        # 同一商品的提交必须等上一条得出终态。
        busy = {}
        for sku, rid, status in self.direct(
                f"SELECT e.seller_sku, v.request_id, v.status FROM execution_events v JOIN executions e USING (client_id, "
                "request_id) WHERE client_id='perf' AND request_id NOT LIKE '%~h%' "
                "AND v.status IN ('SUBMITTING','CONFIRMED') ORDER BY v.id"):
            if status == "SUBMITTING":
                if busy.get(sku, rid) != rid:
                    found.append(f"product overlap {sku}")
                busy[sku] = rid
            elif busy.get(sku) == rid:
                del busy[sku]
        return found

    def measured(self) -> dict:
        m = self.metrics
        return {"transactions": sum(map(len, m.tx.values())), "statements": len(m.sql),
                "tx_ms": summary([v for values in m.tx.values() for v in values]),
                "sql_ms": summary(m.sql), "commit_ms": summary(m.commit), "pool_wait_ms": summary(m.wait),
                "long_tx_over_1s": sum(v > 1 for values in m.tx.values() for v in values),
                "errors": dict(m.errors),
                "by_operation": {name: summary(values) for name, values in sorted(m.tx.items())}}

    def save(self, name, report):
        if directory := os.environ.get("PERF_REPORT_DIR"):
            Path(directory).mkdir(parents=True, exist_ok=True)
            (Path(directory) / f"{name}.json").write_text(json.dumps(report, ensure_ascii=False, indent=1),
                                                          encoding="utf-8")
        print(f"\n[{name}] {json.dumps(report, ensure_ascii=False)}")

    def environment(self) -> dict:
        names = ("version", "innodb_buffer_pool_size", "innodb_flush_log_at_trx_commit", "sync_binlog", "log_bin",
                 "max_connections", "transaction_isolation")
        values = dict(self.direct(f"SHOW VARIABLES WHERE Variable_name IN {names}"))
        round_trip = []
        with self._db.connect() as conn, conn.cursor() as cur:
            for _ in range(200):
                started = time.perf_counter()
                cur.execute("SELECT 1")
                round_trip.append(time.perf_counter() - started)
        return {**values, "round_trip_ms": summary(round_trip), "cpu": os.cpu_count()}


class CapacityTests(PerfCase):
    def grow_history(self, copies):
        """把已完成的记录复制为历史数据，模拟长期运行后的表规模。"""
        for table in ("executions", "execution_events", "approval_executions", "pricing_tasks", "workflow_events"):
            columns = [name for name, extra in self.direct(
                "SELECT COLUMN_NAME, EXTRA FROM information_schema.COLUMNS WHERE TABLE_SCHEMA=DATABASE() AND TABLE_NAME=%s",
                (table,)) if "GENERATED" not in extra and "auto_increment" not in extra]
            chosen = ", ".join(f"CONCAT({c}, '~h', n)" if c in ("request_id", "approval_id") else c for c in columns)
            self.direct(f"INSERT INTO {table} ({', '.join(columns)}) WITH RECURSIVE k(n) AS "
                        f"(SELECT 1 UNION ALL SELECT n+1 FROM k WHERE n<{copies}) SELECT {chosen} FROM {table} JOIN k")
        self.direct("ANALYZE TABLE executions, execution_events, approval_executions, pricing_tasks, workflow_events")

    def explain(self) -> dict:
        """记录关键查询的执行计划。"""
        seen = {}

        class Spy:
            def __init__(self, db):
                self.db = db

            def execute(self, sql, params=()):
                self.last = sql, params
                return self.db.execute(sql, params)

        with tx(self.pool) as db:
            spy = Spy(db)
            queries = {}
            for kind in ("NEW", "POST", "VERIFY", "DELIVERY"):
                WorkflowStore.due_row(spy, "perf", time.time(), kind, claim=True)
                queries[f"claim_{kind}"] = spy.last
            WorkflowStore.find(spy, "perf", "T-00001")
            queries["task_by_request"] = spy.last
            target = (SHOP, "T-SKU-00001", MARKET)
            where = "WHERE shop_code=%s AND seller_sku=%s AND marketplace_id=%s"
            queries["active_product"] = (f"SELECT * FROM executions {where} AND active_guard=1", target)
            queries["approval_by_product"] = (f"SELECT * FROM approval_executions {where} AND approval_id=%s",
                                              (*target, "A-T-00001"))
            queries["execution_history"] = ("SELECT * FROM execution_events WHERE client_id=%s AND request_id=%s ORDER BY id",
                                            ("perf", "T-00001"))
            queries["start_recovery"] = ("SELECT * FROM executions WHERE occupied=1 AND status IN ('PRECHECK','SUBMITTING')",
                                         ())
            for name, (sql, params) in queries.items():
                rows = db.execute("EXPLAIN " + sql, params).fetchall()
                seen[name] = [{k: row[k] for k in ("table", "type", "key", "rows", "Extra")} for row in rows]
        return seen

    def batch(self, name, concurrency, tasks, **extra):
        workflow = self.build(concurrency)
        self.metrics.reset()
        rate, states = self.enqueue_all(workflow, tasks)
        enqueue = {"per_second": rate, **summary(self.metrics.tx["enqueue"])}
        again, repeated = self.enqueue_all(workflow, tasks)
        self.assertEqual((sum(s.newly_enqueued for s in states), sum(s.newly_enqueued for s in repeated)), (len(tasks), 0))
        self.metrics.reset()
        elapsed = self.finish(workflow, len(tasks))
        report = {"tasks": len(tasks), "concurrency": concurrency, "pool_size": max(20, concurrency * 3), **extra,
                  "enqueue": enqueue, "redelivery_per_second": again, "seconds": elapsed,
                  "tasks_per_second": round(len(tasks) / elapsed, 1), "problems": self.problems(tasks),
                  "connections_created": self.pool.created, "connections_recycled": self.pool.discarded - self.pool.broken,
                  "connections_broken": self.pool.broken,
                  **self.measured()}
        self.save(name, report)
        self.assertEqual(report["problems"], [])
        self.assertEqual(self.pool.broken, 0)
        return report

    def test_capacity(self):
        """不同商品：空库一轮，历史增长后再一轮，并保存执行计划。"""
        self.save("environment", self.environment())
        self.batch("capacity-c10", 10, distinct(COUNT))
        self.grow_history(HISTORY)
        rows = {t: self.direct(f"SELECT COUNT(*) FROM {t}")[0][0] for t in ("executions", "pricing_tasks", "execution_events",
                                                                          "workflow_events")}
        self.save("explain", self.explain())
        self.direct("DELETE FROM execution_events WHERE request_id NOT LIKE '%~h%'")
        for table in ("executions", "approval_executions", "pricing_tasks", "workflow_events"):
            self.direct(f"DELETE FROM {table} WHERE request_id NOT LIKE '%~h%'")
        self.batch("capacity-c10-history", 10, distinct(COUNT), history_rows=rows)

    def test_gradient_15(self):
        self.batch("capacity-c15", 15, distinct(COUNT))

    def test_gradient_20(self):
        self.batch("capacity-c20", 20, distinct(COUNT))

    def test_contention_15(self):
        self.batch("contention-c15", 15, contended(COUNT))

    def test_contention_20(self):
        self.batch("contention-c20", 20, contended(COUNT))


@unittest.skipUnless(os.environ.get("PERF_STABILITY_MINUTES"), "set PERF_STABILITY_MINUTES")
class StabilityTests(PerfCase):
    def test_long_run(self):
        """持续入队和处理：连接不泄漏、内存不持续增长、没有长事务和残留领取。"""
        minutes, samples, tasks = float(os.environ["PERF_STABILITY_MINUTES"]), [], []
        interval = 1 / float(os.environ.get("PERF_STABILITY_RATE", "3"))
        workflow = self.build(10)
        stop, errors = threading.Event(), []

        def produce():
            n = 0
            while not stop.is_set():
                item = task(f"S-{n:07}", f"S-SKU-{n % 500:05}", f"{20 + n // 500 % 50}.99")
                try:
                    workflow.enqueue(item)
                except DB_ERRORS as exc:
                    errors.append(repr(exc))
                tasks.append(item)
                n += 1
                stop.wait(interval)

        def sample():
            longest = self.direct("SELECT COALESCE(MAX(TIME), 0), COUNT(*) FROM information_schema.PROCESSLIST "
                                  "WHERE DB=DATABASE() AND COMMAND<>'Sleep' AND ID<>CONNECTION_ID()")[0]
            connections = self.direct("SELECT COUNT(*) FROM information_schema.PROCESSLIST WHERE DB=DATABASE() "
                                      "AND ID<>CONNECTION_ID()")[0][0]
            # 每次采样后清空计时数据，避免探针自身占用的内存掩盖服务的内存变化。
            window = self.measured()
            self.metrics.reset()
            samples.append({"tx_ms": window["tx_ms"], "long_tx_over_1s": window["long_tx_over_1s"],
                            "errors": window["errors"], "minute": round((time.monotonic() - started) / 60, 1), "rss_mb": resident_mb(),
                            "threads": threading.active_count(), "connections": connections,
                            "longest_statement_s": int(longest[0]), "enqueued": len(tasks),
                            "delivered": len(self.receiver.results)})

        async def main():
            async with anyio.create_task_group() as group:
                group.start_soon(workflow.run)
                while time.monotonic() - started < minutes * 60:
                    await anyio.sleep(15)
                    await anyio.to_thread.run_sync(sample)
                stop.set()
                await anyio.to_thread.run_sync(producer.join)
                deadline = time.monotonic() + 120
                while len(self.receiver.results) < len(tasks) and time.monotonic() < deadline:
                    await anyio.sleep(0.1)
                await anyio.sleep(1)
                group.cancel_scope.cancel()

        started, producer = time.monotonic(), threading.Thread(target=produce)
        producer.start()
        try:
            anyio.run(main)
        finally:
            stop.set()
            producer.join()
        report = {"minutes": minutes, "tasks": len(tasks), "enqueue_errors": errors, "problems": self.problems(tasks),
                  "samples": samples, "connections_created": self.pool.created,
                  "connections_recycled": self.pool.discarded - self.pool.broken,
                  "connections_broken": self.pool.broken}
        self.save("stability", report)
        self.assertEqual((report["problems"], errors, self.pool.broken), ([], [], 0))
        self.assertLessEqual(self.pool.created, 30)
        self.assertEqual(sum(s["long_tx_over_1s"] for s in samples), 0)
        self.assertEqual([s["errors"] for s in samples if s["errors"]], [])


if __name__ == "__main__":
    unittest.main()
