"""Tests for trading_system.alerts."""
import unittest
from unittest.mock import MagicMock

from trading_system.alerts import AlertManager, AlertSeverity, LogSink


class TestAlertManager(unittest.TestCase):
    def test_no_alerts_healthy(self):
        am = AlertManager(sinks=[])
        fired = am.evaluate({"kill_switch": False, "drawdown_pct": 0.0, "feed_age_s": 1.0})
        self.assertEqual(fired, [])

    def test_kill_switch_fires(self):
        sink = MagicMock(return_value=True)
        am = AlertManager(sinks=[sink], cooldown_s=0)
        fired = am.evaluate({"kill_switch": True})
        self.assertEqual(len(fired), 1)
        self.assertEqual(fired[0].name, "kill_switch_active")
        sink.assert_called_once()

    def test_cooldown_suppresses(self):
        sink = MagicMock(return_value=True)
        am = AlertManager(sinks=[sink], cooldown_s=1000)
        am.evaluate({"kill_switch": True})
        fired2 = am.evaluate({"kill_switch": True})
        self.assertEqual(fired2, [])
        self.assertEqual(sink.call_count, 1)

    def test_drawdown_warning(self):
        am = AlertManager(sinks=[], cooldown_s=0)
        fired = am.evaluate({"drawdown_pct": -6.0})
        self.assertEqual(len(fired), 1)
        self.assertEqual(fired[0].severity, AlertSeverity.WARNING)

    def test_drawdown_critical(self):
        am = AlertManager(sinks=[], cooldown_s=0)
        fired = am.evaluate({"drawdown_pct": -12.0})
        self.assertEqual(len(fired), 1)
        self.assertEqual(fired[0].severity, AlertSeverity.CRITICAL)

    def test_feed_stale(self):
        am = AlertManager(sinks=[], cooldown_s=0)
        fired = am.evaluate({"feed_age_s": 120.0, "feed_stale_threshold_s": 60.0})
        self.assertEqual(len(fired), 1)
        self.assertEqual(fired[0].name, "feed_stale")

    def test_reconciliation_untrusted(self):
        am = AlertManager(sinks=[], cooldown_s=0)
        fired = am.evaluate({"reconciliation_untrusted": True})
        self.assertEqual(fired[0].name, "reconciliation_untrusted")
        self.assertEqual(fired[0].severity, AlertSeverity.CRITICAL)

    def test_reconciliation_drift_warning(self):
        am = AlertManager(sinks=[], cooldown_s=0)
        fired = am.evaluate({"reconciliation_drift": 2})
        self.assertEqual(fired[0].name, "reconciliation_drift")
        self.assertEqual(fired[0].severity, AlertSeverity.WARNING)

    def test_custom_rule(self):
        am = AlertManager(sinks=[], cooldown_s=0)
        fired = am.evaluate({"custom": [("my_alert", "INFO", "hello", True)]})
        self.assertEqual(len(fired), 1)
        self.assertEqual(fired[0].name, "my_alert")

    def test_history(self):
        am = AlertManager(sinks=[], cooldown_s=0)
        am.evaluate({"kill_switch": True})
        self.assertEqual(len(am.history), 1)

    def test_reset_cooldowns(self):
        am = AlertManager(sinks=[], cooldown_s=1000)
        am.evaluate({"kill_switch": True})
        am.reset_cooldowns()
        fired = am.evaluate({"kill_switch": True})
        self.assertEqual(len(fired), 1)


if __name__ == "__main__":
    unittest.main()
