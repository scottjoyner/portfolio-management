"""Tests for de-risking ladder."""
import unittest

from trading_system.risk.de_risking import de_risk, DeRiskAction, apply_to_positions


class TestDeRisking(unittest.TestCase):
    def test_no_drawdown_full_exposure(self):
        d = de_risk(0.0)
        self.assertEqual(d.exposure_multiplier, 1.0)
        self.assertEqual(d.action, DeRiskAction.NONE)

    def test_small_drawdown_full(self):
        d = de_risk(-1.0)
        self.assertEqual(d.exposure_multiplier, 1.0)

    def test_warning_tier(self):
        d = de_risk(-6.0)
        self.assertEqual(d.exposure_multiplier, 0.75)
        self.assertEqual(d.action, DeRiskAction.REDUCE)

    def test_critical_tier(self):
        d = de_risk(-12.0)
        self.assertEqual(d.exposure_multiplier, 0.5)

    def test_flatten(self):
        d = de_risk(-20.0)
        self.assertEqual(d.exposure_multiplier, 0.0)
        self.assertEqual(d.action, DeRiskAction.FLATTEN)

    def test_halt(self):
        d = de_risk(-35.0)
        self.assertEqual(d.action, DeRiskAction.HALT)

    def test_apply_to_positions_scalars(self):
        out = apply_to_positions({"A": 10.0, "B": 20.0}, 0.5)
        self.assertEqual(out["A"], 5.0)
        self.assertEqual(out["B"], 10.0)

    def test_apply_to_positions_dicts(self):
        out = apply_to_positions({"A": {"target_size": 10.0, "size": 5.0}}, 0.5)
        self.assertEqual(out["A"]["target_size"], 5.0)
        self.assertEqual(out["A"]["size"], 2.5)


if __name__ == "__main__":
    unittest.main()
