"""Tests for concentration limits."""
import unittest

from trading_system.risk.concentration import check_concentration, ConcentrationViolation


class TestConcentration(unittest.TestCase):
    def test_no_violation(self):
        positions = {"A": 50.0, "B": 50.0, "C": 50.0, "D": 50.0}
        v = check_concentration(positions, 200.0)
        self.assertEqual(v, [])

    def test_symbol_violation(self):
        positions = {"A": 180.0, "B": 20.0}
        v = check_concentration(positions, 200.0, default_symbol_cap_pct=0.25)
        self.assertEqual(len(v), 1)
        self.assertEqual(v[0].key, "A")
        self.assertEqual(v[0].kind, "symbol")
        self.assertAlmostEqual(v[0].suggested_trim, 130.0)

    def test_sector_violation(self):
        positions = {"A": 120.0, "B": 60.0, "C": 20.0}
        v = check_concentration(positions, 200.0, sector_map={"A": "tech", "B": "tech", "C": "fin"}, sector_cap_pct=0.5)
        secs = [x for x in v if x.kind == "sector"]
        self.assertEqual(len(secs), 1)
        self.assertEqual(secs[0].key, "tech")

    def test_custom_symbol_cap(self):
        positions = {"A": 40.0, "B": 60.0}
        v = check_concentration(positions, 100.0, symbol_caps={"B": 0.7})
        self.assertEqual(len(v), 1)
        self.assertEqual(v[0].key, "A")
        self.assertEqual(len(v), 1)
        self.assertEqual(v[0].key, "A")

    def test_zero_total(self):
        self.assertEqual(check_concentration({"A": 10.0}, 0.0), [])


if __name__ == "__main__":
    unittest.main()
