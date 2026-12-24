import json
import unittest
from dataclasses import replace

from mq.contract import InvalidMessage, Record, Source, decode, event_id
from pricing.contract import PricingTask


class MessageTests(unittest.TestCase):
    def setUp(self):
        self.data = dict(request_id="r", approval_id="a", operator_id="o", shop="H1-A1",
                         marketplace="UK", seller_sku=" a|B/ ", new_price="42.990")
        self.record = Record(Source("test-a", "epoch-1", "prices"), 2, 10586,
                             b"H1-A1|GB| a|B/ ", json.dumps(self.data).encode())

    def message(self, **changes):
        return replace(self.record, value=json.dumps(self.data | changes).encode())

    def rejected(self, record, expected_id="r"):
        with self.assertRaises(InvalidMessage) as error:
            decode(record)
        self.assertEqual(error.exception.request_id, expected_id)
        self.assertTrue(error.exception.code)
        self.assertNotIn("sensitive", str(error.exception))

    def test_exact_key_and_source_identity(self):
        r = self.record
        self.assertEqual(event_id(r), "v1:test-a:epoch-1:prices:2:10586")
        self.assertEqual(event_id(replace(r, value=None, key=None)), event_id(r))
        for field in ("source_id", "topic_instance_id", "topic"):
            source = replace(r.source, **{field: "other"})
            self.assertNotEqual(event_id(replace(r, source=source)), event_id(r))
        self.assertEqual(decode(r), PricingTask(**(self.data | dict(marketplace="GB", new_price="42.99"))))
        for key in (None, b"", b"H1-A1|UK| a|B/ ", b"H1-A1|GB|a|B/", b"\xff"):
            self.rejected(replace(r, key=key))

    def test_invalid_source_is_not_a_message_error(self):
        for value in ("", "a:b", "a b", "中文"):
            with self.assertRaises(ValueError):
                replace(self.record.source, topic_instance_id=value)
        for changes in (dict(offset=-1), dict(partition=True)):
            with self.assertRaises(ValueError):
                event_id(replace(self.record, **changes))

    def test_optional_fields_and_raw_sku(self):
        sku = " 中|文/%2F "
        r = self.message(seller_sku=sku, expected_current_price="49.900", reason="清货",
                         marketplace="DE", request_id="x" * 128, new_price="1.234")
        task = decode(replace(r, key=("H1-A1|DE|" + sku).encode()))
        self.assertEqual((task.seller_sku, task.expected_current_price, task.reason, task.new_price),
                         (sku, "49.9", "清货", "1.234"))

    def test_fields_longer_than_the_database_columns_are_rejected(self):
        """存不下的字段必须在入队前拒绝并告知平台，不能入队后因写库失败被静默隔离。"""
        sku = "s" * 255
        fits = replace(self.message(approval_id="a" * 128, seller_sku=sku), key=f"H1-A1|GB|{sku}".encode())
        self.assertEqual(decode(fits).seller_sku, sku)
        for field, value in (("approval_id", "a" * 129), ("seller_sku", "s" * 256)):
            with self.subTest(field), self.assertRaises(InvalidMessage) as error:
                decode(self.message(**{field: value}))
            self.assertEqual((error.exception.code, error.exception.request_id), ("INVALID_ARGUMENT", "r"))

    def test_missing_and_invalid_fields(self):
        for name in self.data:
            fields = self.data.copy()
            del fields[name]
            self.rejected(replace(self.record, value=json.dumps(fields).encode()),
                          None if name == "request_id" else "r")
        for name in (*self.data, "reason", "expected_current_price"):
            for value in ("", "  ", None, 1, True, [], {}, "\ud800"):
                with self.subTest(field=name, value=value):
                    self.rejected(self.message(**{name: value}), None if name == "request_id" else "r")
        self.rejected(self.message(request_id="x" * 129), None)
        for changes in (dict(marketplace="uk"), dict(marketplace="ZZ"), dict(shop="unknown"),
                        dict(dry_run=False), dict(token="sensitive"), dict(seller_sku="..")):
            self.rejected(self.message(**changes))

    def test_amount_must_be_positive_decimal_text(self):
        for field in ("new_price", "expected_current_price"):
            for value in (0, 42.99, "0.00", "-1", "+1", "1e2", ".1", "1.", "1,000", " 1"):
                self.rejected(self.message(**{field: value}))

    def test_duplicate_keys_and_invalid_documents(self):
        prefix = self.record.value[:-1]
        self.rejected(replace(self.record, value=prefix + b', "reason":"a","reason":"a"}'))
        self.rejected(replace(self.record, value=prefix + b', "approval_id":"a"}'))
        for value in (None, b"", b"[]", b"null", b"\xff", prefix, self.record.value + b"{}",
                      b'{"value":' + self.record.value + b'}', prefix + b', "extra":NaN}',
                      prefix + b', "request_id":"r"}', prefix + b', "request_id":"other"}'):
            self.rejected(replace(self.record, value=value), None)
