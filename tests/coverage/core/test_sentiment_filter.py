"""Tests for sentiment filter."""
import unittest

from trading_system.sentiment.gate import SentimentGate
from trading_system.sentiment.filter import filter_sentiment_signals


class TestSentimentFilter(unittest.TestCase):
    def test_drops_when_disabled(self):
        g = SentimentGate(min_samples=5)
        sigs = [{"score": 0.5}, {"score": 0.3}]
        self.assertEqual(filter_sentiment_signals(g, sigs), [])

    def test_filters_zero_score(self):
        g = SentimentGate(min_samples=1)
        for _ in range(5):
            g.record(True)
        sigs = [{"score": 0.5}, {"score": 0.0}]
        out = filter_sentiment_signals(g, sigs)
        self.assertEqual(len(out), 1)

    def test_passes_all_when_enabled(self):
        g = SentimentGate(min_samples=1)
        for _ in range(5):
            g.record(True)
        sigs = [{"score": 0.5}, {"score": -0.3}]
        out = filter_sentiment_signals(g, sigs)
        self.assertEqual(len(out), 2)


if __name__ == "__main__":
    unittest.main()
