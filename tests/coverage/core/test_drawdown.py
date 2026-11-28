"""Tests for existing drawdown tracker."""
import unittest

from trading_system.risk.drawdown import DrawdownTracker, DrawdownMonitor


class TestDrawdownTracker(unittest.TestCase):
    def test_initial(self):
        t = DrawdownTracker()
        self.assertEqual(t.drawdown_pct, 0.0)
        self.assertFalse(t.halted)

    def test_update_peak(self):
        t = DrawdownTracker()
        t.update(100.0)
        self.assertEqual(t.peak_value, 100.0)
        self.assertAlmostEqual(t.drawdown_pct, 0.0)

    def test_drawdown(self):
        t = DrawdownTracker()
        t.update(100.0)
        t.update(90.0)
        self.assertAlmostEqual(t.drawdown_pct, 0.1)

    def test_halt_threshold(self):
        t = DrawdownTracker(halt_threshold=0.1)
        t.update(100.0)
        t.update(85.0)
        self.assertTrue(t.halted)

    def test_reset(self):
        t = DrawdownTracker()
        t.update(100.0)
        t.update(80.0)
        t.reset()
        self.assertEqual(t.peak_value, 0.0)


class TestDrawdownMonitor(unittest.TestCase):
    def test_get_tracker(self):
        m = DrawdownMonitor()
        t = m.get_tracker("p1")
        self.assertIsNotNone(t)
        self.assertIs(m.get_tracker("p1"), t)

    def test_update_and_halted(self):
        m = DrawdownMonitor()
        m.set_halt_threshold("p1", 0.1)
        m.update("p1", 100.0)
        m.update("p1", 85.0)
        self.assertTrue(m.is_halted("p1"))


if __name__ == "__main__":
    unittest.main()
