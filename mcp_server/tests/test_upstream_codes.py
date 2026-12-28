"""刊登平台错误码分类（#26）：预查决定是否重试，提交决定判拒、未发送还是继续回查。"""
import unittest
from unittest.mock import patch

from integrations.sp_http import UpstreamError
from pricing.upstream_codes import precheck_failure, submit_verdict


def error(code, data=None, http=200, **kwargs):
    return UpstreamError("x", http_status=http, server_code=code, data=data, **kwargs)


class UpstreamCodeTests(unittest.TestCase):
    def test_submit_verdict(self):
        cases = [
            (error(70001, {"http_status": 400, "issues": []}), "REJECTED"),
            (error(70001, {"http_status": 200, "issues": [{"severity": "ERROR"}]}), "REJECTED"),
            (error(70001, {"http_status": 200, "status": "INVALID"}), "REJECTED"),
            (error(17, {"status": "INVALID"}, http=400), "REJECTED"),
            (error(17, {"status": "INVALID"}, http=429), "UNKNOWN"),
            (error(70001, {"http_status": 200, "status": "ACCEPTED", "submissionId": "s1"}), "UNKNOWN"),
            *[(error(70001, {"http_status": status}), "UNKNOWN") for status in (408, 429, 500, 503)],
            *[(error(70001, {"http_status": status}), "UNKNOWN") for status in (None, "400", True, 302.5)],
            (error(70001, {"issues": []}), "UNKNOWN"),
            *[(error(code), "UNKNOWN") for code in (10001, 10002, 20001, 70005, 70001, 10500)],
            (error(None, http=502), "UNKNOWN"),
            (error(None, http=401, known_not_submitted=True), "NOT_SENT"),
        ]
        for failure, verdict in cases:
            with self.subTest(code=failure.server_code, http=failure.http_status, data=failure.data):
                self.assertEqual(submit_verdict(failure), verdict)

    def test_confirmed_codes_become_not_sent(self):
        with patch("pricing.upstream_codes.CONFIRMED_NOT_SENT", frozenset({10002})):
            self.assertEqual(submit_verdict(error(10002)), "NOT_SENT")
            self.assertEqual(submit_verdict(error(10001)), "UNKNOWN")

    def test_precheck_failure(self):
        disabled = "店铺 x 当前 status='inactive', 只有 'active' 的店铺可调用平台接口(请先启用店铺)"
        expected = {(10001, None): ("INVALID_ARGUMENT", False), (10002, None): ("UNSUPPORTED_SHOP", False),
                    (70005, None): ("PRICE_NOT_AVAILABLE", False), (20001, disabled): ("UPSTREAM_FORBIDDEN", False),
                    (20001, "无可用凭证(proxy)"): ("UPSTREAM_AUTH_FAILED", True),
                    (20001, None): ("UPSTREAM_AUTH_FAILED", True),
                    (70001, None): ("UPSTREAM_READ_FAILED", True), (10500, None): ("UPSTREAM_READ_FAILED", True)}
        for (code, message), (reason, retry) in expected.items():
            with self.subTest(code=code, message=message):
                result = precheck_failure(code, message)
                self.assertEqual((result[0], result[2]), (reason, retry))
        for unknown in (99999, None, "70001"):
            self.assertIsNone(precheck_failure(unknown, None))
