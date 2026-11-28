"""Tests for RiskController."""
import unittest

from trading_system.risk.controller import RiskController


class TestRiskController(unittest.TestCase):
    def test_full_exposure_initially(self):
        rc = RiskController()
        d = rc.update(100.0)
        self.assertAlmostEqual(d.exposure_multiplier, 1.0)

    def test_drawdown_reduces_exposure(self):
        rc = RiskController()
        rc.update(100.0)
        d = rc.update(90.0)
        self.assertLess(d.exposure_multiplier, 1.0)

    def test_halt_on_large_drawdown(self):
        rc = RiskController(halt_threshold=0.1)
        rc.update(100.0)
        d = rc.update(70.0)
        self.assertTrue(rc.is_halted())
        self.assertEqual(d.action.value, "HALT")

    def test_alerts_fired(self):
        from trading_system.alerts import AlertManager
        am = AlertManager(sinks=[], cooldown_s=0)
        rc = RiskController(alert_manager=am)
        rc.update(100.0)
        rc.update(70.0)
        self.assertGreater(len(am.history), 0)


if __name__ == "__main__":
    unittest.main()
