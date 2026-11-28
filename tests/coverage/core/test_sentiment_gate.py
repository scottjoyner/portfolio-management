"""Tests for sentiment gate."""
import unittest

from trading_system.sentiment.gate import SentimentGate


class TestSentimentGate(unittest.TestCase):
    def test_disabled_before_min_samples(self):
        g = SentimentGate(min_samples=5)
        for _ in range(3):
            g.record(True)
        self.assertFalse(g.enabled())
        self.assertFalse(g.allow_signal(0.5))

    def test_enabled_after_good_performance(self):
        g = SentimentGate(min_samples=5, min_hit_rate=0.5)
        for _ in range(10):
            g.record(True)
        self.assertTrue(g.enabled())
        self.assertTrue(g.allow_signal(0.3))

    def test_disabled_on_poor_performance(self):
        g = SentimentGate(min_samples=5, min_hit_rate=0.6)
        for _ in range(10):
            g.record(False)
        self.assertFalse(g.enabled())
        self.assertFalse(g.allow_signal(0.3))

    def test_allow_requires_nonzero_score(self):
        g = SentimentGate(min_samples=5)
        for _ in range(10):
            g.record(True)
        self.assertFalse(g.allow_signal(0.0))

    def test_hit_rate(self):
        g = SentimentGate(min_samples=1)
        g.record(True)
        g.record(False)
        self.assertAlmostEqual(g.hit_rate, 0.5)


if __name__ == "__main__":
    unittest.main()
