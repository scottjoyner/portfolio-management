"""Tests for multi-timeframe confirmation."""
import unittest

from trading_system.multitf.confirmation import tf_confirmation


class TestTFConfirmation(unittest.TestCase):
    def test_all_agree_boosts(self):
        m = tf_confirmation(0.8, 0.7, 0.6)
        self.assertGreater(m, 1.0)

    def test_disagreement_penalizes(self):
        m = tf_confirmation(0.8, -0.7, -0.6)
        self.assertLess(m, 1.0)

    def test_single_timeframe(self):
        m = tf_confirmation(0.5)
        self.assertGreaterEqual(m, 0.5)
        self.assertLessEqual(m, 1.5)

    def test_bounds(self):
        m = tf_confirmation(1.0, 1.0, 1.0)
        self.assertLessEqual(m, 1.5)
        m2 = tf_confirmation(-1.0, 1.0, -1.0)
        self.assertGreaterEqual(m2, 0.5)

    def test_zero_composite_neutral(self):
        m = tf_confirmation(0.0, 0.0)
        self.assertAlmostEqual(m, 1.0)


if __name__ == "__main__":
    unittest.main()
