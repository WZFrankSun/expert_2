"""本机模拟的刊登系统 `/api/sp` 与预警平台接收端。只监听 127.0.0.1，记录每一次调用供核对。"""
import json
import threading
import time
from collections import Counter, defaultdict
from decimal import Decimal
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, unquote, urlsplit

from catalog import CURRENCY, Item
from config import MARKETPLACES, SHOPS

API_KEY, RESULT_TOKEN, NOTICE_TOKEN = "drill-api-key", "drill-result-token", "drill-notice-token"


class World:
    """两个外部系统的共享状态。钩子在应答之前触发，用来在最不利的时刻中断服务。"""

    def __init__(self, items: list[Item], *, get_delay=0.2, post_delay=0.5, effect_delay=3.0, ack_delay=0.05):
        self.get_delay, self.post_delay, self.effect_delay, self.ack_delay = get_delay, post_delay, effect_delay, ack_delay
        self.lock = threading.Lock()
        self.products = {}
        for item in items:
            key = SHOPS[item.shop], MARKETPLACES[item.market], item.sku
            self.products.setdefault(key, dict(price=item.price, currency=CURRENCY[item.market],
                                               behavior=item.behavior, reads=0, issues=[], pending=[]))
        self.ack_behavior = {i.request_id: i.behavior for i in items if i.behavior.startswith("ack_")}
        self.gets, self.posts, self.results, self.notices, self.errors = [], [], [], [], []
        self.saved, self.conflicts = {}, []
        self.inflight, self.overlaps = Counter(), []
        self.counts, self.hooks = Counter(), defaultdict(list)
        self.results_down = threading.Event()

    def hook(self, kind: str, ordinal: int, action) -> None:
        self.hooks[kind, ordinal].append(action)

    def reached(self, kind: str) -> None:
        with self.lock:
            self.counts[kind] += 1
            actions = self.hooks.pop((kind, self.counts[kind]), [])
        for action in actions:
            action()

    # ---- 刊登系统 ----
    def product(self, shop_code, marketplace_id, sku):
        item = self.products.get((shop_code, marketplace_id, sku))
        if item is not None:
            now = time.monotonic()
            while item["pending"] and item["pending"][0][0] <= now:
                item["price"] = item["pending"].pop(0)[1]
        return item

    def get_listing(self, shop_code, marketplace_id, sku):
        start = time.monotonic()
        time.sleep(self.get_delay)
        with self.lock:
            self.gets.append((start, sku))
            item = self.product(shop_code, marketplace_id, sku)
            if item is None or item["behavior"] == "missing":
                return 404, {"code": 404, "message": "listing not found", "data": None}
            if item["behavior"] == "shop_disabled":
                return 200, {"code": 20001, "msg": "店铺状态为 disabled，只有 'active' 的店铺可以调用", "data": None}
            item["reads"] += 1
            if item["behavior"] == "flaky_read" and item["reads"] <= 2:
                return 503, {"code": 503, "message": "temporary failure", "data": None}
            return 200, {"code": 0, "message": "ok", "data": {"body": {
                "summaries": [{"marketplaceId": marketplace_id, "productType": "HOME", "status": ["BUYABLE"]}],
                "attributes": {"purchasable_offer": [
                    {"audience": "B2B", "marketplace_id": marketplace_id, "currency": item["currency"],
                     "our_price": [{"schedule": [{"value_with_tax": 1.11}]}]},
                    {"audience": "ALL", "marketplace_id": marketplace_id, "currency": item["currency"],
                     "our_price": [{"schedule": [{"value_with_tax": float(item["price"])}]}]}]},
                "issues": item["issues"]}}}

    def post_price(self, raw: bytes):
        start = time.monotonic()
        body = json.loads(raw, parse_float=Decimal)
        if (set(body) != {"shop_code", "marketplace_id", "sku", "new_price", "confirm"} or body["confirm"] is not True
                or isinstance(body["new_price"], str)):
            with self.lock:
                self.errors.append(("bad price body", sorted(body)))
            return 400, {"code": 400, "message": "bad request", "data": None}
        sku, price = body["sku"], str(body["new_price"])
        with self.lock:
            self.inflight[sku] += 1
            if self.inflight[sku] > 1:
                self.overlaps.append(sku)
            submission = f"SIM-{len(self.posts) + 1:05}"
            self.posts.append(dict(at=start, done=start, sku=sku, price=price, submission=submission))
            item = self.product(body["shop_code"], body["marketplace_id"], sku)
            behavior = item["behavior"]
            if behavior not in ("invalid", "refused", "issue", "stuck"):
                item["pending"].append((start + self.post_delay + self.effect_delay, price))
            if behavior == "issue":
                item["issues"].append(dict(severity="ERROR", code="90220", message="price rejected",
                                           submissionId=submission, attributeNames=["purchasable_offer"]))
        self.reached("POST_RECEIVED")
        time.sleep(9.5 if behavior == "post_timeout" else self.post_delay)
        with self.lock:
            self.inflight[sku] -= 1
            next(p for p in reversed(self.posts) if p["submission"] == submission)["done"] = time.monotonic()
        if behavior == "post_502":
            return 502, {"code": 502, "message": "bad gateway", "data": None}
        if behavior == "invalid":
            return 200, {"code": 0, "message": "ok", "data": {"status": "INVALID", "submissionId": None, "issues": [
                dict(severity="ERROR", code="4000003", message="invalid price", attributeNames=["purchasable_offer"])]}}
        if behavior == "refused":  # 刊登平台把 Amazon 的拒绝包装成 HTTP 200 加业务错误码
            return 200, {"code": 70001, "msg": "Amazon 返回 400", "data": {"http_status": 400, "issues": [
                dict(severity="ERROR", code="4000003", message="invalid price", attributeNames=["purchasable_offer"])]}}
        return 200, {"code": 0, "message": "ok", "data": {"status": "ACCEPTED", "submissionId": submission, "issues": [],
                                                          "old_price": item["price"], "new_price": price}}

    # ---- 预警平台 ----
    def save_result(self, raw: bytes):
        body = json.loads(raw)
        request_id = body["request_id"]
        time.sleep(self.ack_delay)
        with self.lock:
            down = self.results_down.is_set()
            earlier = sum(r["request_id"] == request_id for r in self.results)
            self.results.append(dict(at=time.monotonic(), request_id=request_id, refused=down))
            if down:
                return 503, {"code": 50001, "message": "maintenance"}
            if earlier == 0 and self.ack_behavior.get(request_id) == "ack_500":
                return 500, None
            if earlier == 0 and self.ack_behavior.get(request_id) == "ack_50001":
                return 200, {"code": 50001, "message": "busy"}
            if self.saved.setdefault(request_id, dict(body=body, at=time.monotonic()))["body"] != body:
                self.conflicts.append(request_id)
                return 409, {"code": 40901, "message": "conflict"}
        self.reached("RESULT_SAVED")
        return 200, {"code": 0, "message": "已保存"}

    def save_notice(self, raw: bytes):
        with self.lock:
            self.notices.append(json.loads(raw))
        return 200, {"code": 0, "message": "ok"}


class _Server(ThreadingHTTPServer):
    daemon_threads = True
    request_queue_size = 128


class Simulator:
    def __init__(self, world: World):
        self.world = world

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, *args):
                pass

            def handle_one_request(self):
                try:
                    super().handle_one_request()
                except (ConnectionError, TimeoutError):  # 被测服务被强制结束时连接会断开
                    self.close_connection = True

            def reply(self, status, body):
                raw = b"" if body is None else json.dumps(body, ensure_ascii=False).encode()
                self.send_response(status)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def do_GET(self):
                url = urlsplit(self.path)
                parts, query = url.path.split("/"), parse_qs(url.query)
                if len(parts) != 5 or parts[1:4] != ["api", "sp", "listings"]:
                    world.errors.append(("bad path", self.path))
                    return self.reply(404, None)
                if self.headers.get("X-API-Key") != API_KEY:
                    world.errors.append(("bad key", "GET"))
                    return self.reply(401, None)
                self.reply(*world.get_listing(query["shop_code"][0], query["marketplace_id"][0], unquote(parts[4])))

            def do_POST(self):
                raw = self.rfile.read(int(self.headers["Content-Length"]))
                route = {"/api/sp/price": (("X-API-Key", API_KEY), world.post_price),
                         "/api/amazon/price/result": (("Authorization", "Bearer " + RESULT_TOKEN), world.save_result),
                         "/api/amazon/price/exception": (("Authorization", "Bearer " + NOTICE_TOKEN), world.save_notice)}
                (header, expected), action = route[self.path]
                if self.headers.get(header) != expected:
                    world.errors.append(("bad credential", self.path))
                    return self.reply(401, None)
                self.reply(*action(raw))

        self.server = _Server(("127.0.0.1", 0), Handler)
        self.url = f"http://127.0.0.1:{self.server.server_address[1]}"
        threading.Thread(target=self.server.serve_forever, daemon=True).start()

    def close(self):
        self.server.shutdown()
        self.server.server_close()
