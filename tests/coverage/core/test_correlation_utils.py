"""Tests for correlation utilities."""
import unittest
import math

from trading_system.analytics.correlation import pearson, correlation_matrix, max_correlation_with_portfolio


class TestCorrelation(unittest.TestCase):
    def test_perfect_positive(self):
        self.assertAlmostEqual(pearson([1, 2, 3], [2, 4, 6]), 1.0)

    def test_perfect_negative(self):
        self.assertAlmostEqual(pearson([1, 2, 3], [6, 4, 2]), -1.0)

    def test_empty(self):
        self.assertEqual(pearson([], []), 0.0)

    def test_constant_zero(self):
        self.assertEqual(pearson([1, 1, 1], [1, 2, 3]), 0.0)

    def test_matrix(self):
        m = correlation_matrix({"A": [1, 2, 3], "B": [2, 4, 6]})
        self.assertAlmostEqual(m["A"]["B"], 1.0)
        self.assertAlmostEqual(m["A"]["A"], 1.0)

    def test_max_corr(self):
        mc = max_correlation_with_portfolio("C", [1, 2, 3], {"A": [1, 2, 3], "B": [3, 2, 1]})
        self.assertAlmostEqual(mc, 1.0)


if __name__ == "__main__":
    unittest.main()
