"""Tests for trade journal."""
import unittest

from trading_system.journal.trade_journal import TradeJournal


class TestTradeJournal(unittest.TestCase):
    def test_record_and_verify(self):
        j = TradeJournal()
        e = j.record("BUY", "BTC", 1.0, 100.0, reason="signal")
        self.assertTrue(e.verify())
        self.assertTrue(j.verify_all())

    def test_tamper_detected(self):
        j = TradeJournal()
        e = j.record("BUY", "BTC", 1.0, 100.0)
        e.price = 200.0
        self.assertFalse(e.verify())
        self.assertFalse(j.verify_all())

    def test_by_symbol(self):
        j = TradeJournal()
        j.record("BUY", "BTC", 1.0, 100.0)
        j.record("BUY", "ETH", 2.0, 200.0)
        self.assertEqual(len(j.by_symbol("BTC")), 1)

    def test_export(self):
        j = TradeJournal()
        j.record("BUY", "BTC", 1.0, 100.0)
        data = j.export()
        self.assertEqual(len(data), 1)
        self.assertEqual(data[0]["symbol"], "BTC")


if __name__ == "__main__":
    unittest.main()
