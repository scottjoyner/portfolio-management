"""Tests for correlation-aware sizing."""
import unittest

from trading_system.sizing.correlation import size_position, correlation_multiplier


class TestCorrelationSizing(unittest.TestCase):
    def test_no_correlation_full_size(self):
        d = size_position(100.0, [0.1, -0.2, 0.3])
        self.assertAlmostEqual(d.adjusted_size, 100.0)
        self.assertAlmostEqual(d.multiplier, 1.0)

    def test_empty_correlations(self):
        d = size_position(100.0, [])
        self.assertAlmostEqual(d.adjusted_size, 100.0)

    def test_high_correlation_reduces(self):
        d = size_position(100.0, [0.9])
        self.assertLess(d.adjusted_size, 100.0)
        self.assertGreater(d.adjusted_size, 0.0)

    def test_perfect_correlation_max_penalty(self):
        d = size_position(100.0, [1.0], max_penalty=0.5)
        self.assertAlmostEqual(d.adjusted_size, 50.0)

    def test_min_size_skips(self):
        d = size_position(1.0, [1.0], max_penalty=0.99, min_size=0.5)
        # adjusted = 0.01 < 0.5 -> skipped
        self.assertEqual(d.adjusted_size, 0.0)
        self.assertEqual(d.multiplier, 0.0)

    def test_multiplier_interpolation(self):
        m = correlation_multiplier([0.85], threshold=0.7, max_penalty=0.5)
        self.assertGreater(m, 0.5)
        self.assertLess(m, 1.0)

    def test_negative_correlation_uses_abs(self):
        m = correlation_multiplier([-0.95], threshold=0.7, max_penalty=0.5)
        self.assertLess(m, 1.0)


if __name__ == "__main__":
    unittest.main()
