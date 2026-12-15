import unittest
from datetime import UTC, datetime
from decimal import Decimal

from mcp_server.contract import resolve_target
from mcp_server.listing import listing_data, parse_listing


class ListingTests(unittest.TestCase):
    def setUp(self):
        self.target = resolve_target("H4-A1", "DEMO-SKU", "FR")
        self.at = datetime(2026, 12, 14, tzinfo=UTC)

    def parse(self, offers, summaries=(), issues=()):
        return parse_listing(self.target, {
            "summaries": list(summaries), "issues": list(issues),
            "attributes": {"purchasable_offer": offers},
        }, self.at)

    def offer(self, currency="EUR", amount="49.99", audience="ALL"):
        return {
            "currency": currency, "audience": audience,
            "marketplace_id": self.target.marketplace_id,
            "our_price": [{"schedule": [{"value_with_tax": amount}]}],
        }

    def test_selected_b2c_price_currency_and_matching_summary(self):
        snapshot = self.parse([self.offer("USD", 20, "B2B"), self.offer()], [
            {"marketplaceId": "elsewhere", "productType": "OTHER"},
            {"marketplaceId": self.target.marketplace_id, "productType": "SHADE_SAIL", "status": ["BUYABLE"]},
        ])
        self.assertEqual(snapshot.price, Decimal("49.99"))
        self.assertEqual(snapshot.currency, "EUR")
        self.assertEqual(snapshot.product_type, "SHADE_SAIL")
        self.assertEqual(listing_data(snapshot)["current_price"], "49.99")
        self.assertEqual(listing_data(snapshot)["listing_status"], ["BUYABLE"])

    def test_incomplete_first_eligible_offer_is_not_mixed_with_next(self):
        snapshot = self.parse([{"audience": "ALL"}, self.offer()])
        self.assertIsNone(snapshot.currency)
        self.assertIsNone(snapshot.price)

    def test_missing_product_type_and_malformed_schedule(self):
        self.assertIsNone(self.parse([self.offer()]).product_type)
        self.assertEqual(self.parse([self.offer()]).price, Decimal("49.99"))
        self.assertIsNone(self.parse([{"our_price": [{"schedule": [None]}]}]).price)
