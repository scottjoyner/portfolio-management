"""Tests for alert state builder."""
import unittest

from trading_system.alerts import AlertManager
from trading_system.alerts_state import build_alert_state


class TestAlertState(unittest.TestCase):
    def test_kill_switch(self):
        st = build_alert_state(kill_switch=True)
        am = AlertManager(sinks=[], cooldown_s=0)
        fired = am.evaluate(st)
        self.assertEqual(fired[0].name, "kill_switch_active")

    def test_drawdown(self):
        st = build_alert_state(drawdown_pct=-12.0)
        am = AlertManager(sinks=[], cooldown_s=0)
        fired = am.evaluate(st)
        self.assertEqual(fired[0].severity.value, "CRITICAL")

    def test_feed_stale(self):
        st = build_alert_state(feed_age_s=120.0, feed_stale_threshold_s=60.0)
        am = AlertManager(sinks=[], cooldown_s=0)
        fired = am.evaluate(st)
        self.assertEqual(fired[0].name, "feed_stale")

    def test_reconciliation(self):
        st = build_alert_state(reconciliation_untrusted=True, reconciliation_drift=3)
        am = AlertManager(sinks=[], cooldown_s=0)
        fired = am.evaluate(st)
        self.assertEqual(fired[0].name, "reconciliation_untrusted")

    def test_custom(self):
        st = build_alert_state(custom=[("x", "INFO", "msg", True)])
        am = AlertManager(sinks=[], cooldown_s=0)
        fired = am.evaluate(st)
        self.assertEqual(fired[0].name, "x")


if __name__ == "__main__":
    unittest.main()
