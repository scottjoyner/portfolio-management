"""Tests for composite position sizer."""
import unittest

from trading_system.sizing.position_sizer import size_with_risk


class TestPositionSizer(unittest.TestCase):
    def test_full_size_no_risk(self):
        r = size_with_risk(100.0, 0.0)
        self.assertAlmostEqual(r.final_size, 100.0)
        self.assertAlmostEqual(r.exposure_multiplier, 1.0)

    def test_drawdown_reduces(self):
        r = size_with_risk(100.0, -12.0)
        self.assertLess(r.final_size, 100.0)
        self.assertAlmostEqual(r.exposure_multiplier, 0.5)

    def test_concentration_skips(self):
        r = size_with_risk(100.0, 0.0, concentration_violation=True)
        self.assertEqual(r.final_size, 0.0)
        self.assertFalse(r.concentration_ok)

    def test_correlation_reduces(self):
        r = size_with_risk(100.0, 0.0, correlations=[0.95])
        self.assertLess(r.final_size, 100.0)

    def test_halt_flattens(self):
        r = size_with_risk(100.0, -35.0)
        self.assertEqual(r.final_size, 0.0)


if __name__ == "__main__":
    unittest.main()
