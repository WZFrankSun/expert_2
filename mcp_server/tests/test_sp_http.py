import json
import unittest
from decimal import Decimal
from unittest.mock import Mock

import requests

from integrations.sp_http import SpHttpClient, UpstreamError
from pricing.contract import resolve_target, safe_text


def response(status, content):
    result = requests.Response()
    result.status_code = status
    result._content = content.encode()
    return result


class HttpTests(unittest.TestCase):
    def setUp(self):
        self.session = Mock(spec=requests.Session)
        self.http = SpHttpClient("https://upstream.invalid", "test-token", session=self.session)
        self.target = resolve_target("H4-A1", "DEMO# 001", "UK")

    def test_listing_path_and_query(self):
        self.session.get.return_value = response(200, '{"code":0,"data":{"body":{"price":42.99}}}')
        self.assertEqual(self.http.get_item(self.target), {"price": Decimal("42.99")})
        args, kwargs = self.session.get.call_args
        self.assertTrue(args[0].endswith("/api/sp/listings/DEMO%23%20001"))
        self.assertEqual(self.target.marketplace, "GB")
        self.assertEqual(kwargs["params"], {
            "shop_code": self.target.shop_code, "marketplace_id": self.target.marketplace_id,
        })

    def test_one_post_with_exact_json(self):
        self.session.post.return_value = response(307, "")
        with self.assertRaises(UpstreamError):
            self.http.modify_price(self.target, Decimal("42.99"))
        self.session.post.assert_called_once()
        args, kwargs = self.session.post.call_args
        self.assertTrue(args[0].endswith("/api/sp/price"))
        self.assertFalse(kwargs["allow_redirects"])
        payload = json.loads(kwargs["data"], parse_float=Decimal)
        self.assertEqual(payload, {
            "shop_code": self.target.shop_code, "marketplace_id": self.target.marketplace_id,
            "sku": self.target.seller_sku, "new_price": Decimal("42.99"), "confirm": True,
        })

    def test_gateway_error_preserves_status_and_not_raw_content(self):
        self.session.post.return_value = response(502, "<html>private gateway detail</html>")
        with self.assertRaises(UpstreamError) as caught:
            self.http.modify_price(self.target, Decimal("42.99"))
        self.assertEqual(caught.exception.http_status, 502)
        self.assertFalse(caught.exception.known_not_submitted)
        self.assertNotIn("private gateway detail", str(caught.exception))

    def test_business_code_and_acknowledgement_are_separate(self):
        self.session.post.return_value = response(200, '{"code":0,"data":{"status":"INVALID"}}')
        self.assertEqual(self.http.modify_price(self.target, Decimal("42.99")), {"status": "INVALID"})
        self.session.post.return_value = response(200, '{"code":17,"data":{"status":"INVALID"}}')
        with self.assertRaises(UpstreamError) as caught:
            self.http.modify_price(self.target, Decimal("42.99"))
        self.assertEqual(caught.exception.server_code, 17)
        self.assertEqual(caught.exception.data, {"status": "INVALID"})

    def test_issue_messages_redact_bare_service_key_on_all_reply_paths(self):
        raw_issue = {"severity": "ERROR", "message": "echoed test-token verbatim"}
        self.session.get.return_value = response(200, json.dumps({"code": 0, "data": {"body": {"issues": [raw_issue]}}}))
        self.assertNotIn("test-token", json.dumps(self.http.get_item(self.target)))
        self.session.post.return_value = response(200, json.dumps({"code": 0, "data": {"issues": [raw_issue]}}))
        self.assertNotIn("test-token", json.dumps(self.http.modify_price(self.target, Decimal("42.99"))))
        self.session.post.return_value = response(400, json.dumps({"code": 17, "data": {"issues": [raw_issue]}}))
        with self.assertRaises(UpstreamError) as caught:
            self.http.modify_price(self.target, Decimal("42.99"))
        self.assertNotIn("test-token", json.dumps(caught.exception.data))

    def test_credentials_in_common_formats_are_removed(self):
        for text in (
            "refresh_token=SECRET", 'body {"access_token":"SECRET"} end', '{"token": "SECRET"}', "client_secret=SECRET&x=1",
            "Authorization: Basic SECRET", "authorization: bearer SECRET", "Bearer SECRET", "x-api-key: SECRET",
            '{\\"refresh_token\\":\\"SECRET\\"}', "password = 'SECRET'", "api_key=SECRET", "x-amz-access-token: SECRET",
        ):
            with self.subTest(text=text):
                self.assertNotIn("SECRET", safe_text(text))
                self.assertIn("[redacted]", safe_text(text))
        for text in ("The access token has expired", "Basic information is missing", "账号未授权，seller=ABC, code=20001"):
            self.assertEqual(safe_text(text), text)

    def test_error_message_is_kept_without_the_service_key(self):
        self.session.get.return_value = response(200, json.dumps(
            {"code": 20001, "msg": "x-api-key: test-token 失败", "data": None}))
        with self.assertRaises(UpstreamError) as caught:
            self.http.get_item(self.target)
        self.assertEqual(caught.exception.server_code, 20001)
        self.assertIn("[redacted]", caught.exception.server_msg)
        self.assertIn("失败", caught.exception.server_msg)
        self.assertNotIn("test-token", caught.exception.server_msg)
        for body in ('{"code":1,"msg":{"a":1}}', '{"code":1}', "[]"):
            self.session.get.return_value = response(200, body)
            with self.assertRaises(UpstreamError) as caught:
                self.http.get_item(self.target)
            self.assertIsNone(caught.exception.server_msg)

    def test_malformed_numeric_and_deep_json_keep_http_status(self):
        for malformed in (
            '{"code":0,"data":{"price":1e99999999999999999999}}',
            "[" * 2500 + "0" + "]" * 2500,
        ):
            self.session.post.return_value = response(200, malformed)
            with self.assertRaises(UpstreamError) as caught:
                self.http.modify_price(self.target, Decimal("42.99"))
            self.assertEqual(caught.exception.http_status, 200)
            self.assertFalse(caught.exception.known_not_submitted)
