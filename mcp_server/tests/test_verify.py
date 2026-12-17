from integrations.sp_http import UpstreamError
from test_update import PricingCase, quote


class VerifyTests(PricingCase):
    def test_only_matching_price_and_currency_complete_verification(self):
        self.update()
        self.http.get_item.side_effect = [
            quote("49.99"), quote("42.99", "GBP"), quote("42.99", "EUR"),
        ]
        self.assertEqual(self.query(request_id="r")["data"]["execution_status"], "SUBMITTED")
        mismatch = self.query(request_id="r")["data"]
        self.assertEqual(mismatch["execution_status"], "SUBMITTED")
        self.assertEqual(mismatch["observed_currency"], "GBP")
        confirmed = self.query(request_id="r")["data"]
        self.assertEqual(confirmed["execution_status"], "CONFIRMED")
        self.assertNotIn("observed_currency", confirmed)
        self.http.get_item.reset_mock()
        self.assertEqual(self.query(request_id="r")["data"]["execution_status"], "CONFIRMED")
        self.http.get_item.assert_not_called()
        self.http.modify_price.assert_called_once()

    def test_issue_requires_current_submission_link(self):
        historic = {"severity": "ERROR", "submissionId": "different", "attributeNames": ["purchasable_offer"]}
        self.update()
        self.http.get_item.return_value = quote("42.99", issues=[historic])
        self.assertEqual(self.query(request_id="r")["data"]["execution_status"], "CONFIRMED")
        self.http.modify_price.return_value = {"status": "ACCEPTED", "submissionId": "s2"}
        self.update(request_id="r2", approval_id="new", new_price="45.00")
        self.http.get_item.return_value = quote("42.99", issues=[dict(historic, submissionId="s2")])
        self.assertEqual(self.query(request_id="r2")["data"]["execution_status"], "REJECTED")

    def test_read_error_and_recovery_of_unknown_without_second_post(self):
        self.http.modify_price.side_effect = UpstreamError("timeout")
        self.update()
        self.http.get_item.side_effect = [UpstreamError("temporary"), quote("42.99")]
        failed_read = self.query(request_id="r")
        self.assertTrue(failed_read["retryable"])
        self.assertEqual(failed_read["data"]["execution_status"], "UNKNOWN")
        result = self.query(request_id="r")
        self.assertEqual(result["data"]["execution_status"], "CONFIRMED")
        self.assertIsNone(result["data"]["amazon_submission_id"])
        self.http.modify_price.assert_called_once()

    def test_wrong_target_does_not_read_listing(self):
        self.update()
        self.http.get_item.reset_mock()
        self.assertEqual(self.query(request_id="r", seller_sku="different")["code"], "REQUEST_ID_CONFLICT")
        self.http.get_item.assert_not_called()

    def test_similar_price_attribute_name_does_not_reject_current_submission(self):
        self.update()
        issues = [{"severity": "ERROR", "submissionId": "s1", "attributeNames": ["unrelated_our_price"]}]
        self.http.get_item.return_value = quote("49.99", issues=issues)
        self.assertEqual(self.query(request_id="r")["data"]["execution_status"], "SUBMITTED")
