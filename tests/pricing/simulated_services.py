"""Isolated simulated listing service and result receiver for load tests. No network, no real prices."""

import logging
import sys
import tempfile
import threading
import time
from pathlib import Path

_ROOT = Path(__file__).resolve().parents[2]
sys.path[:0] = [str(_ROOT), str(_ROOT / "tests" / "support")]

import anyio
import requests

from db import migrate
from integrations.result_http import ResultHttpClient
from mcp_server.tools import answer_tool
from mysql_env import create_test_database, drop_test_database, load_config
from pricing.db.pool import ConnectParams, make_pool
from pricing.service import ClientAccess, PricingService
from pricing.store import ExecutionStore
from pricing.workflow import PricingWorkflow, WorkflowPolicy
from pricing.workflow_store import PricingTask

START_PRICE = "49.99"
TARGET_PRICE = "42.99"
SHOP, MARKET = "H4-A1", "FR"
CLOCK_TOLERANCE = 0.005  # Limiter start stamp vs. simulator entry stamp, same thread.


def quote(price: str) -> dict:
    return {"attributes": {"purchasable_offer": [
        {"currency": "EUR", "our_price": [{"schedule": [{"value_with_tax": price}]}]},
    ]}, "issues": []}


class SimulatedListing:
    """Stand-in for SpHttpClient. A price takes effect `effect_delay` seconds after an accepted POST."""

    def __init__(self, *, get_delay=0.2, post_delay=0.5, effect_delay=5.0, clock=time.monotonic):
        self.get_delay, self.post_delay, self.effect_delay = get_delay, post_delay, effect_delay
        self.clock = clock
        self.lock = threading.Lock()
        self.effective = {}
        self.calls = []
        self.inflight = self.peak = 0

    def _enter(self):
        with self.lock:
            self.inflight += 1
            self.peak = max(self.peak, self.inflight)
        return self.clock()

    def _leave(self, record):
        with self.lock:
            self.inflight -= 1
            self.calls.append(record)

    def get_item(self, target, *, timeout=None):
        start = self._enter()
        time.sleep(self.get_delay)
        end = self.clock()
        with self.lock:
            effective = self.effective.get(target.seller_sku)
        price = TARGET_PRICE if effective is not None and end >= effective else START_PRICE
        self._leave(dict(kind="GET", sku=target.seller_sku, start=start, end=end, price=price))
        return quote(price)

    def modify_price(self, target, new_price):
        start = self._enter()
        time.sleep(self.post_delay)
        end = self.clock()
        with self.lock:
            self.effective.setdefault(target.seller_sku, end + self.effect_delay)
        self._leave(dict(kind="POST", sku=target.seller_sku, start=start, end=end, price=str(new_price)))
        return {"status": "ACCEPTED", "submissionId": f"SIM-{target.seller_sku}"}


class SimulatedReceiver:
    """requests.Session stand-in for the result endpoint. Records every delivery, including duplicates."""

    def __init__(self, *, delay=0.2, clock=time.monotonic):
        self.delay, self.clock = delay, clock
        self.lock = threading.Lock()
        self.calls = []

    def post(self, url, *, json, **kwargs):
        start = self.clock()
        time.sleep(self.delay)
        reply = requests.Response()
        reply.status_code = 204
        reply._content_consumed = True
        with self.lock:
            self.calls.append(dict(kind="RESULT", request_id=json["request_id"], status=json["status"],
                                   start=start, end=self.clock()))
        return reply

    def delivered(self) -> set[str]:
        with self.lock:
            return {call["request_id"] for call in self.calls}


class _ErrorCounter(logging.Handler):
    def __init__(self):
        super().__init__(logging.ERROR)
        self.count = 0

    def emit(self, record):
        self.count += 1


def max_in_window(starts: list[float], width: float = 1.0) -> int:
    """Largest number of starts inside any half-open window [s, s + width)."""
    starts = sorted(starts)
    best, low = 0, 0
    for high, value in enumerate(starts):
        while starts[low] <= value - width + CLOCK_TOLERANCE:
            low += 1
        best = max(best, high - low + 1)
    return best


def run_batch(count: int, concurrency: int, *, mcp: int = 0, timeout: float | None = None) -> dict:
    """Run `count` distinct queued tasks (plus `mcp` updates accepted over MCP) through the real workflow."""
    listing, receiver = SimulatedListing(), SimulatedReceiver()
    errors = _ErrorCounter()
    logging.getLogger().addHandler(errors)
    timeout = timeout if timeout is not None else 300 + count * 2.0
    # 每批使用一个独立的随机测试库（受测试账号权限和库名前缀保护），结束后删除；绝不连接业务库。
    config, database = load_config(), create_test_database()
    migrate.apply(database.connect)
    pool = make_pool(ConnectParams(config.host, config.port, config.user, config.password, database.name),
                     max(20, concurrency * 3))
    with tempfile.TemporaryDirectory() as directory:
        store = ExecutionStore(pool, Path(directory))
        service = PricingService(listing, store)
        access = ClientAccess("load-test", True, True, frozenset({SHOP}), frozenset({MARKET}))
        client = ResultHttpClient("http://receiver.invalid/results", session=receiver)
        workflow = PricingWorkflow(service, access, client, policy=WorkflowPolicy(concurrency=concurrency))
        tasks = [PricingTask(request_id=f"LOAD-{i:04}", shop=SHOP, seller_sku=f"SKU-{i:04}", marketplace=MARKET,
                             approval_id=f"APR-{i:04}", operator_id="load-operator", new_price=TARGET_PRICE)
                 for i in range(count)]
        mcp_tasks = [PricingTask(request_id=f"MCP-{i:04}", shop=SHOP, seller_sku=f"MCP-{i:04}", marketplace=MARKET,
                                 approval_id=f"MCP-APR-{i:04}", operator_id="mcp-operator", new_price=TARGET_PRICE)
                     for i in range(mcp)]
        mcp_results = []

        async def main():
            async with anyio.create_task_group() as group:
                group.start_soon(workflow.run)
                for task in tasks:
                    await anyio.to_thread.run_sync(workflow.enqueue, task)
                for task in mcp_tasks:  # Accepted while the batch is running, processed by the same workflow.
                    group.start_soon(mcp_update, task)
                deadline = time.monotonic() + timeout
                expected = {task.request_id for task in tasks + mcp_tasks}
                while time.monotonic() < deadline and not (
                        expected <= receiver.delivered() and len(mcp_results) == 2 * len(mcp_tasks)):
                    await anyio.sleep(0.5)
                group.cancel_scope.cancel()

        async def mcp_update(task):
            arguments = dict(request_id=task.request_id, shop=task.shop, seller_sku=task.seller_sku,
                             marketplace=task.marketplace, approval_id=task.approval_id,
                             operator_id=task.operator_id, new_price=task.new_price, dry_run=False)
            for _ in range(2):  # The caller resends the same request after it was answered.
                reply = await answer_tool(service, access, "update_amazon_listing_price", arguments, workflow)
                mcp_results.append(reply.structuredContent)

        try:
            store.recover_on_start()
            started = time.monotonic()
            anyio.run(main)
            states = {task.request_id: workflow.get(task.request_id) for task in tasks + mcp_tasks}
        finally:
            logging.getLogger().removeHandler(errors)
            pool.close()
            drop_test_database(database)
    return build_report(count, concurrency, started, tasks + mcp_tasks, states, listing, receiver, mcp_results, errors.count)


def build_report(count, concurrency, started, tasks, states, listing, receiver, mcp_results, errors) -> dict:
    calls = sorted(listing.calls, key=lambda c: c["start"])
    by_sku = {}
    for call in calls:
        by_sku.setdefault(call["sku"], []).append(call)
    deliveries = {}
    for call in receiver.calls:
        deliveries.setdefault(call["request_id"], []).append(call)
    records = []
    for task in tasks:
        own = by_sku.get(task.seller_sku, [])
        posts = [c for c in own if c["kind"] == "POST"]
        t0 = posts[0]["end"] if posts else None
        verifies = [c for c in own if c["kind"] == "GET" and t0 is not None and c["start"] >= t0]
        state = states.get(task.request_id)
        outcome = (state.outcome or {}) if state is not None else {}
        delivered = deliveries.get(task.request_id, [])
        records.append(dict(
            request_id=task.request_id, posts=len(posts), t0=None if t0 is None else round(t0 - started, 3),
            submit_end=None if t0 is None else round(t0 - started, 3),
            verify_starts=[round(c["start"] - started, 3) for c in verifies],
            verify_prices=[c["price"] for c in verifies],
            status=outcome.get("status"), delivery_status=None if state is None else state.delivery_status,
            deliveries=len(delivered),
            delivered_at=round(delivered[0]["end"] - started, 3) if delivered else None,
        ))
    starts = {kind: [c["start"] for c in calls if c["kind"] == kind] for kind in ("GET", "POST")}
    starts["RESULT"] = [c["start"] for c in receiver.calls]
    submitted = [r["submit_end"] for r in records if r["submit_end"] is not None]
    delivered = [r["delivered_at"] for r in records if r["delivered_at"] is not None]
    return dict(
        count=count, concurrency=concurrency, records=records,
        submitted_by=max(submitted) if submitted else None,
        delivered_by=max(delivered) if delivered else None,
        confirmed=sum(r["status"] == "CONFIRMED" for r in records),
        price_posts=sum(r["posts"] for r in records), mcp_results=mcp_results,
        lost=sum(r["deliveries"] == 0 for r in records),
        duplicates=sum(max(0, r["deliveries"] - 1) for r in records),
        peak_concurrency=listing.peak,
        rate_peaks={kind: max_in_window(values) if values else 0 for kind, values in starts.items()},
        verifications=sum(len(r["verify_starts"]) for r in records),
        errors=errors,
    )


def check(report: dict, *, submit_limit: float | None = 300, deliver_limit: float | None = 600,
          rates=(("GET", 5), ("POST", 2), ("RESULT", 5)), window: float = 60.0, attempts: int = 3) -> list[str]:
    """Every violated expectation, per task and per batch. An empty list means the report passes."""
    problems = []
    for r in report["records"]:
        rid = r["request_id"]
        if r["deliveries"] == 0:
            problems.append(f"{rid}: lost")
        if r["deliveries"] > 1:
            problems.append(f"{rid}: delivered {r['deliveries']} times")
        if r["posts"] != 1:
            problems.append(f"{rid}: {r['posts']} price posts")
        if r["status"] != "CONFIRMED":
            problems.append(f"{rid}: status {r['status']}")
        starts = r["verify_starts"]
        if not 1 <= len(starts) <= attempts:
            problems.append(f"{rid}: {len(starts)} verifications")
        if starts and r["t0"] is not None and starts[-1] - r["t0"] > window + CLOCK_TOLERANCE:
            problems.append(f"{rid}: verification outside {window:g}s window")
        prices = r["verify_prices"]
        if TARGET_PRICE in prices and prices.index(TARGET_PRICE) != len(prices) - 1:
            problems.append(f"{rid}: verification continued after confirmation")
    if submit_limit is not None and (report["submitted_by"] is None or report["submitted_by"] > submit_limit):
        problems.append(f"batch: submissions finished at {report['submitted_by']}s > {submit_limit}s")
    if deliver_limit is not None and (report["delivered_by"] is None or report["delivered_by"] > deliver_limit):
        problems.append(f"batch: deliveries finished at {report['delivered_by']}s > {deliver_limit}s")
    if report["peak_concurrency"] > report["concurrency"]:
        problems.append(f"batch: peak concurrency {report['peak_concurrency']} > {report['concurrency']}")
    for kind, cap in rates:
        if report["rate_peaks"].get(kind, 0) > cap:
            problems.append(f"batch: {kind} {report['rate_peaks'][kind]}/s > {cap}/s")
    return problems
