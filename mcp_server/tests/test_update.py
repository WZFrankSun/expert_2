import unittest
from unittest.mock import Mock

from dbcase import MySQLTestCase

from integrations.sp_http import UpstreamError
from pricing.service import ClientAccess, PricingService


def quote(price="49.99", currency="EUR", issues=None):
    return {"attributes": {"purchasable_offer": [
        {"currency": currency, "our_price": [{"schedule": [{"value_with_tax": price}]}]},
    ]}, "issues": issues or []}


class PricingCase(MySQLTestCase):
    def setUp(self):
        super().setUp()
        self.store = self.execution_store()
        self.http = Mock()
        self.http.get_item.return_value = quote()
        self.http.modify_price.return_value = {"status": "ACCEPTED", "submissionId": "s1"}
        self.service = PricingService(self.http, self.store)
        self.access = ClientAccess("client", True, True, frozenset({"H4-A1"}), frozenset({"FR", "GB"}))
        self.target = {"shop": "H4-A1", "seller_sku": "DEMO-SKU", "marketplace": "FR"}

    def update(self, **overrides):
        params = dict(self.target, request_id="r", approval_id="a", operator_id="o", new_price="42.99", dry_run=False)
        params.update(overrides)
        return self.service.update_price(self.access, **params)

    def query(self, **overrides):
        return self.service.get_price(self.access, **(self.target | overrides))


class UpdateTests(PricingCase):
    def test_preview_and_no_change_do_not_post(self):
        self.assertEqual(self.update(dry_run=True)["data"]["execution_status"], "VALIDATED")
        self.assertIsNone(self.store.get("client", "r"))
        self.assertEqual(self.update(new_price="49.99")["data"]["execution_status"], "NO_CHANGE")
        self.http.modify_price.assert_not_called()

    def test_precision_rejects_and_releases(self):
        result = self.update(new_price="42.999")
        self.assertEqual(result["code"], "INVALID_ARGUMENT")
        self.assertEqual(result["data"]["execution_status"], "REJECTED")
        self.assertEqual(self.update(request_id="r2", approval_id="new")["data"]["execution_status"], "SUBMITTED")

    def test_fields_longer_than_the_database_columns_are_rejected(self):
        self.target["seller_sku"] = "s" * 255
        self.assertEqual(self.update(approval_id="a" * 128)["data"]["execution_status"], "SUBMITTED")
        self.assertEqual(self.update(request_id="r2", approval_id="a" * 129)["code"], "INVALID_ARGUMENT")
        self.target["seller_sku"] = "s" * 256
        self.assertEqual(self.update(request_id="r3")["code"], "INVALID_ARGUMENT")
        self.http.modify_price.assert_called_once()

    def test_recorded_submission_and_normalized_replay(self):
        self.assertEqual(self.update()["data"]["amazon_submission_id"], "s1")
        self.assertEqual(self.update(new_price="042.990")["data"]["execution_status"], "SUBMITTED")
        self.assertEqual(self.update(new_price="43.00")["code"], "REQUEST_ID_CONFLICT")
        self.http.modify_price.assert_called_once()

    def test_post_timeout_keeps_original_request_and_target(self):
        self.http.modify_price.side_effect = UpstreamError("timeout")
        self.assertEqual(self.update()["data"]["execution_status"], "UNKNOWN")
        self.assertEqual(self.update(request_id="r2")["code"], "LISTING_BUSY")
        self.assertEqual(self.update()["data"]["execution_status"], "UNKNOWN")
        self.http.modify_price.assert_called_once()

    def test_submission_result_invalid_or_incomplete_acknowledgement(self):
        self.http.modify_price.return_value = {"status": "INVALID"}
        self.assertEqual(self.update()["data"]["execution_status"], "REJECTED")
        self.http.modify_price.return_value = {"status": "ACCEPTED"}
        self.assertEqual(self.update(request_id="r2", approval_id="new")["data"]["execution_status"], "UNKNOWN")

    def test_receipt_with_unrelated_error_keeps_target_reserved(self):
        self.http.modify_price.return_value = {
            "status": "ACCEPTED", "submissionId": "s1",
            "issues": [{"severity": "ERROR", "submissionId": "old", "attributeNames": ["purchasable_offer"]}],
        }
        self.assertEqual(self.update()["data"]["execution_status"], "SUBMITTED")
        self.assertEqual(self.update(request_id="r2")["code"], "LISTING_BUSY")
        self.http.modify_price.assert_called_once()

    def test_transient_precheck_reuses_request(self):
        self.http.get_item.side_effect = [UpstreamError("timeout"), quote()]
        self.assertTrue(self.update()["retryable"])
        self.http.modify_price.assert_not_called()
        self.assertEqual(self.update()["data"]["execution_status"], "SUBMITTED")

    def test_permissions_confirmation_and_current_price(self):
        self.assertEqual(self.update(approval_id=" ")["code"], "APPROVAL_REQUIRED")
        self.assertEqual(self.update(shop="H1-A1")["code"], "FORBIDDEN")
        self.assertEqual(self.update(expected_current_price="48.99")["code"], "PRICE_CHANGED_SINCE_APPROVAL")
        self.assertEqual(self.query()["data"]["current_price"], "49.99")
        self.http.modify_price.assert_not_called()

    def test_price_already_at_target_wins_over_stale_expected_price(self):
        # 上一次改价生效后重新发起，带来的仍是旧现价：目标已达到，不能报“现价已变化”。
        self.http.get_item.return_value = quote("42.99")
        result = self.update(expected_current_price="49.99")
        self.assertEqual((result["ok"], result["code"]), (True, "PRICE_ALREADY_AT_TARGET"))
        self.http.modify_price.assert_not_called()

    def test_stale_expected_price_still_blocks_other_cases(self):
        self.http.get_item.return_value = quote("45.00")
        self.assertEqual(self.update(expected_current_price="49.99")["code"], "PRICE_CHANGED_SINCE_APPROVAL")
        self.http.get_item.return_value = quote("42.99")
        preview = self.update(request_id="preview", expected_current_price="49.99", dry_run=True)
        self.assertEqual(preview["code"], "PRICE_CHANGED_SINCE_APPROVAL")
        self.http.modify_price.assert_not_called()

    def test_read_only_identity_cannot_submit_even_when_scope_matches(self):
        self.access = ClientAccess("client", True, False, self.access.allowed_shops, self.access.allowed_marketplaces)
        self.assertEqual(self.update()["code"], "FORBIDDEN")
        self.http.get_item.assert_not_called()
        self.http.modify_price.assert_not_called()
