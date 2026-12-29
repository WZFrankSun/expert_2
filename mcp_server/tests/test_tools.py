import json
import unittest
from unittest.mock import Mock

from pricing.service import ClientAccess, PricingService, tool_result
from dbcase import call_pricing_tool
from mcp_server.tools import tool_definitions


class ToolTests(unittest.TestCase):
    def setUp(self):
        self.access = ClientAccess("client", True, False, frozenset({"H4-A1"}), frozenset({"GB"}))
        self.service = Mock(spec=PricingService)
        self.service.get_price.return_value = tool_result("PRICE_QUERY_SUCCESS", "ok", ok=True)
        self.service.update_price.return_value = tool_result("FORBIDDEN", "denied")
        self.query = {"shop": "H4-A1", "seller_sku": "DEMO-SKU", "marketplace": "GB"}
        self.update = self.query | {"request_id": "r", "approval_id": "a", "operator_id": "o", "new_price": "42.99"}

    def test_definitions_and_required_fields_match_spec(self):
        definitions = {tool.name: tool.inputSchema for tool in tool_definitions()}
        self.assertEqual(set(definitions), {"get_amazon_listing_price", "update_amazon_listing_price"})
        self.assertEqual(set(definitions["update_amazon_listing_price"]["required"]), set(self.update))

    def test_no_extra_or_mistyped_tool_parameters(self):
        for invalid in ({"currency": "GBP"}, {"product_type": "X"}, {"dry_run": "false"}):
            with self.subTest(invalid=invalid):
                result = call_pricing_tool(self.service, self.access, "update_amazon_listing_price", self.update | invalid)
                self.assertTrue(result.isError)
                self.assertEqual(result.structuredContent["code"], "INVALID_ARGUMENT")
        self.service.update_price.assert_not_called()

    def test_preview_default_and_structured_error(self):
        result = call_pricing_tool(self.service, self.access, "update_amazon_listing_price", self.update)
        self.service.update_price.assert_called_once_with(self.access, **self.update, dry_run=True)
        self.assertTrue(result.isError)
        self.assertEqual(result.structuredContent["code"], "FORBIDDEN")
        self.assertEqual(json.loads(result.content[0].text), result.structuredContent)

    def test_upstream_error_details_stay_internal(self):
        trace = {"stage": "QUERY", "http_status": 200, "server_code": 70001, "message": "internal detail"}
        self.service.get_price.return_value = tool_result(
            "UPSTREAM_READ_FAILED", "暂时无法读取刊登报价", retryable=True, data={"upstream_error": trace, "shop": "H4-A1"})
        result = call_pricing_tool(self.service, self.access, "get_amazon_listing_price", self.query)
        self.assertEqual(result.structuredContent["data"], {"shop": "H4-A1"})
        self.assertNotIn("internal detail", result.content[0].text)

    def test_confirmation_validation_has_its_own_code(self):
        bad = {k: v for k, v in self.update.items() if k != "approval_id"}
        result = call_pricing_tool(self.service, self.access, "update_amazon_listing_price", bad)
        self.assertEqual(result.structuredContent["code"], "APPROVAL_REQUIRED")
        self.service.update_price.assert_not_called()

    def test_query_success_reuses_text_json(self):
        result = call_pricing_tool(self.service, self.access, "get_amazon_listing_price", self.query)
        self.assertFalse(result.isError)
        self.assertEqual(json.loads(result.content[0].text), result.structuredContent)
