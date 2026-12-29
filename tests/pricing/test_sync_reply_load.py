"""并发验证：真实时钟、临时测试库、模拟刊登服务，多条正式改价同时到达，检查当场返回的结果。

设置 SYNC_LOAD=1 才运行，每个场景约 60 秒，可以分别启动三个进程同时跑。
"""
import json
import os
import time
import unittest
from collections import Counter

import anyio

from simulated_services import START_PRICE, SimulatedListing, max_in_window, quote
from db_case import MySQLTestCase
from mcp_server.tools import answer_tool
from pricing.service import ClientAccess, PricingService
from pricing.workflow import PricingWorkflow, WorkflowPolicy

SUCCESS = {"PRICE_UPDATE_CONFIRMED", "PRICE_ALREADY_AT_TARGET"}


class Listing(SimulatedListing):
    """同一商品可先后改成不同价格，每次受理后 effect_delay 秒生效。"""

    def __init__(self, **options):
        super().__init__(**options)
        self.prices = {}

    def current(self, sku, at):
        done = [price for effective, price in self.prices.get(sku, []) if effective <= at]
        return done[-1] if done else START_PRICE

    def get_item(self, target, *, timeout=None):
        super().get_item(target, timeout=timeout)
        with self.lock:
            return quote(self.current(target.seller_sku, self.clock()))

    def modify_price(self, target, new_price):
        reply = super().modify_price(target, new_price)
        with self.lock:
            self.prices.setdefault(target.seller_sku, []).append((self.clock() + self.effect_delay, str(new_price)))
        return reply


@unittest.skipUnless(os.environ.get("SYNC_LOAD") == "1", "set SYNC_LOAD=1 (about 60 seconds per scenario)")
class SyncReplyLoadTests(MySQLTestCase):
    pool_size = 12  # 与 PRICING_MYSQL_POOL_SIZE 默认值一致

    def send(self, requests, *, effect_delay=8.0, settle=8.0):
        """同时发出全部请求，返回 {请求编号: (返回内容, 等待秒数)}；全部返回后后台再运行 settle 秒。"""
        self.listing = Listing(effect_delay=effect_delay)
        access = ClientAccess("load-test", True, True, frozenset({"H4-A1"}), frozenset({"FR"}))
        service = PricingService(self.listing, self.execution_store())
        self.workflow = PricingWorkflow(service, access, None, policy=WorkflowPolicy())
        replies = {}

        async def one(request_id, sku, price):
            started = time.monotonic()
            reply = await answer_tool(service, access, "update_amazon_listing_price", {
                "request_id": request_id, "approval_id": f"A-{request_id}", "operator_id": "load", "shop": "H4-A1",
                "seller_sku": sku, "marketplace": "FR", "new_price": price, "dry_run": False}, self.workflow)
            replies[request_id] = reply.structuredContent, time.monotonic() - started

        async def main():
            async with anyio.create_task_group() as background:
                background.start_soon(self.workflow.run)
                async with anyio.create_task_group() as callers:
                    for request in requests:
                        callers.start_soon(one, *request)
                await anyio.sleep(settle)
                background.cancel_scope.cancel()

        anyio.run(main)
        posts = [call for call in self.listing.calls if call["kind"] == "POST"]
        report = dict(replies=len(replies), codes=Counter(reply["code"] for reply, _ in replies.values()),
                      slowest=round(max(wait for _, wait in replies.values()), 2), posts=len(posts),
                      post_peak=max_in_window([call["start"] for call in posts]) if posts else 0)
        print(f"\n[{self._testMethodName}] {json.dumps(report, ensure_ascii=False)}")
        self.assertEqual(len(replies), len(requests))
        self.assertLessEqual(report["slowest"], 55)
        self.assertLessEqual(report["post_peak"], 2)
        for request_id, _, price in requests:
            self.check(request_id, price, replies[request_id][0])
        return replies, posts

    def check(self, request_id, price, reply):
        """返回内容必须与数据库中的结论和实际发出的改价一致。"""
        state = self.workflow.get(request_id)
        sku = state.task.seller_sku
        sent = sum(call["price"] == price for call in self.listing.calls if call["kind"] == "POST" and call["sku"] == sku)
        with self.subTest(request_id):
            self.assertLessEqual(sent, 1)
            if reply["ok"]:
                self.assertIn(reply["code"], SUCCESS)
                self.assertEqual(reply["data"]["actual_price"], price)
                self.assertIn(state.outcome["status"], {"CONFIRMED", "NO_CHANGE"})
            elif reply["code"] == "CANCELLED_BEFORE_SUBMISSION":
                self.assertEqual((sent, state.outcome["status"]), (0, "CANCELLED"))
            else:
                self.assertEqual((reply["code"], sent), ("PRICE_VERIFICATION_TIMEOUT", 1))

    def test_40_requests_together_all_succeed(self):
        replies, posts = self.send([(f"R{i:03}", f"SKU-{i:03}", "42.99") for i in range(40)])
        self.assertEqual(Counter(reply["code"] for reply, _ in replies.values()), {"PRICE_UPDATE_CONFIRMED": 40})
        self.assertEqual(len(posts), 40)

    def test_100_requests_together_never_change_a_cancelled_price(self):
        replies, posts = self.send([(f"R{i:03}", f"SKU-{i:03}", "42.99") for i in range(100)])
        cancelled = sum(reply["code"] == "CANCELLED_BEFORE_SUBMISSION" for reply, _ in replies.values())
        self.assertGreater(cancelled, 0)
        self.assertEqual(len(posts), 100 - cancelled)

    def test_same_listing_is_changed_one_by_one(self):
        replies, posts = self.send([(f"R{i}", "SKU-1", price) for i, price in enumerate(("42.99", "41.99", "40.99"))])
        posts.sort(key=lambda call: call["start"])
        for before, after in zip(posts, posts[1:]):
            self.assertGreaterEqual(after["start"], before["end"] + self.listing.effect_delay)  # 前一条生效后才改下一条
        self.assertEqual(len(posts), sum(reply["code"] != "CANCELLED_BEFORE_SUBMISSION" for reply, _ in replies.values()))


if __name__ == "__main__":
    unittest.main()
