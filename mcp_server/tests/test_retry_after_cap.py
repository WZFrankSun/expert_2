"""Server-supplied Retry-After values are clamped, and MCP never waits unbounded for quota (#22)."""
import io
import tempfile
import unittest
from dataclasses import asdict
from decimal import Decimal
from pathlib import Path
from time import monotonic, time
from unittest.mock import Mock, patch

import requests

from integrations.exception_http import ExceptionHttpClient, json_acknowledgement
from integrations.result_http import ResultHttpClient
from integrations.retry_after import retry_after
from integrations.sp_http import SpHttpClient, UpstreamError
from pricing import service as service_module
from pricing.contract import PricingTask, resolve_target
from pricing.rate_limit import RateLimits
from pricing.service import ClientAccess, PricingService
from pricing.store import ExecutionStore
from test_update import quote


def throttled(value: str) -> requests.Response:
    reply = requests.Response()
    reply.status_code = 429
    reply.headers["Retry-After"] = value
    reply._content = b""
    reply._content_consumed = True
    reply.raw = io.BytesIO(b"")
    return reply


class RetryAfterCapTests(unittest.TestCase):
    def test_parser_clamps_seconds_and_dates(self):
        self.assertEqual(retry_after("30", 100.0, cap=60), 130.0)
        self.assertEqual(retry_after("3600", 100.0, cap=60), 160.0)
        self.assertEqual(retry_after("Fri, 31 Dec 9999 23:59:59 GMT", 100.0, cap=60), 160.0)
        self.assertEqual(retry_after("0", 100.0, cap=60), 100.0)
        self.assertEqual(retry_after("3600", 100.0), 3700.0)  # Unbounded only when no cap is given.

    def test_listing_service_wait_is_capped_at_sixty_seconds(self):
        session = Mock(spec=requests.Session)
        session.get.return_value = throttled("86400")
        client = SpHttpClient("http://listing.invalid", "key", session=session)
        target = resolve_target("H4-A1", "DEMO-SKU", "FR")
        with self.assertRaises(UpstreamError) as caught:
            client.get_item(target)
        self.assertLessEqual(caught.exception.retry_at - caught.exception.detected_at, 60)
        session.post.return_value = throttled("Fri, 31 Dec 9999 23:59:59 GMT")
        with self.assertRaises(UpstreamError) as caught:
            client.modify_price(target, Decimal("1"))
        self.assertLessEqual(caught.exception.retry_at - caught.exception.detected_at, 60)

    def test_result_and_exception_receivers_are_capped_at_three_hundred_seconds(self):
        session = Mock(spec=requests.Session)
        session.post.return_value = throttled("86400")
        attempt = ResultHttpClient("http://receiver.invalid/results", session=session).send({"request_id": "r"})
        self.assertLessEqual(attempt.retry_at - time(), 300)
        self.assertGreater(attempt.retry_at - time(), 290)
        client = ExceptionHttpClient("http://receiver.invalid/notices", token="t",
                                     acknowledge=json_acknowledgement(0), clock=lambda: 100.0)
        with patch("requests.Session.post", return_value=throttled("86400")):
            attempt = client.send(b"{}")
        self.assertEqual(attempt.retry_at, 400.0)


class ManualQuotaTimeoutTests(unittest.TestCase):
    def setUp(self):
        temp = self.enterContext(tempfile.TemporaryDirectory())
        self.http = Mock()
        self.http.get_item.return_value = quote()
        self.http.modify_price.return_value = {"status": "ACCEPTED", "submissionId": "s1"}
        self.service = PricingService(self.http, ExecutionStore(Path(temp) / "state.sqlite3"))
        self.service.limits = RateLimits()
        self.access = ClientAccess("client", True, True, frozenset({"H4-A1"}), frozenset({"FR"}))
        self.enterContext(patch.object(service_module, "MANUAL_QUOTA_WAIT", 0.2))

    def test_manual_permit_gives_up_after_timeout(self):
        self.service.limits.defer("GET", 3600)
        started = monotonic()
        self.assertIsNone(self.service.limits.manual_permit("GET", timeout=0.1))
        self.assertLess(monotonic() - started, 1)
        self.assertEqual(self.service.limits.reserved["GET"], 0)

    def test_blocked_read_returns_retryable_rate_limit(self):
        self.service.limits.defer("GET", 3600)
        started = monotonic()
        result = self.service.get_price(self.access, shop="H4-A1", seller_sku="DEMO-SKU", marketplace="FR")
        self.assertLess(monotonic() - started, 2)
        self.assertEqual((result["code"], result["retryable"]), ("UPSTREAM_RATE_LIMITED", True))
        self.http.get_item.assert_not_called()

    def test_blocked_submission_keeps_retryable_precheck_and_never_posts(self):
        task = PricingTask(request_id="req-1", shop="H4-A1", seller_sku="DEMO-SKU", marketplace="FR",
                           approval_id="approval-1", operator_id="operator-1", new_price="42.99")
        self.service.limits.defer("POST", 3600)
        started = monotonic()
        result = self.service.update_price(self.access, **asdict(task), dry_run=False)
        self.assertLess(monotonic() - started, 2)
        self.assertEqual((result["code"], result["retryable"]), ("UPSTREAM_RATE_LIMITED", True))
        self.assertEqual(result["data"]["execution_status"], "PRECHECK")
        self.http.modify_price.assert_not_called()
        self.service.limits.blocked["POST"] = 0
        replay = self.service.update_price(self.access, **asdict(task), dry_run=False)
        self.assertEqual(replay["data"]["execution_status"], "SUBMITTED")
        self.assertEqual(self.http.modify_price.call_count, 1)
