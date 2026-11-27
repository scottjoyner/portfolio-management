"""Focused tests for the dashboard P/L attribution routes and summary.

The route table is built inside ``DashboardHandler.do_GET``, so every alias is
driven through the real dispatcher with the summary function patched. The
summary tests stub out the state store and on-disk operator state; no network
or persistent state is touched.
"""

import inspect
import json
import unittest
from unittest import mock

import trading_system.ui.dashboard_server as ds

PNL_ROUTES = (
    "/pnl/attribution",
    "/pnl-attribution",
    "/pnl_attribution",
    "/api/pnl-attribution",
    "/api/pnl_attribution",
)

SAMPLE_TRADES = [
    {"symbol": "BTC", "currency": "BTC", "strategy": "s1", "pnl_usd": 10.0,
     "timestamp": "2026-01-01T12:00:00"},
    {"symbol": "BTC", "currency": "BTC", "strategy": "s1", "pnl_usd": -3.0,
     "timestamp": "2026-01-02T12:00:00"},
    {"symbol": "ETH", "currency": "ETH", "strategy": "s2", "pnl_usd": 5.0,
     "timestamp": "2026-01-03T12:00:00"},
]

SAMPLE_POSITIONS = [
    {"symbol": "BTC", "quantity": 1.0, "avg_cost": 100.0, "current_price": 105.0},
]


def make_handler(path):
    """Minimal handler using the real dispatcher and a captured JSON response."""
    h = ds.DashboardHandler.__new__(ds.DashboardHandler)
    h.path = path
    h._json_response = mock.MagicMock()
    return h


class TestPnLAttributionRoutes(unittest.TestCase):
    def test_all_pnl_routes_dispatch_to_summary(self):
        payload = {"realized_usd": 12.0, "unrealized_usd": 5.0, "total_usd": 17.0}
        summary = mock.Mock(return_value=payload)
        # A stale api_pnl_attribution would win only if a route still named it.
        with (
            mock.patch.object(ds, "_pnl_attribution_summary", summary),
            mock.patch.object(ds, "api_pnl_attribution", mock.Mock(), create=True) as stale,
        ):
            for path in PNL_ROUTES:
                with self.subTest(path=path):
                    summary.reset_mock()
                    stale.reset_mock()
                    h = make_handler(path)
                    h.do_GET()
                    summary.assert_called_once_with()
                    stale.assert_not_called()
                    h._json_response.assert_called_once()
                    args, kwargs = h._json_response.call_args
                    self.assertEqual(json.loads(args[0]), payload)
                    self.assertEqual(kwargs.get("status"), 200)

    def test_no_undefined_api_pnl_attribution_reference(self):
        self.assertFalse(hasattr(ds, "api_pnl_attribution"))
        self.assertNotIn("api_pnl_attribution", inspect.getsource(ds.DashboardHandler.do_GET))


class TestPnLAttributionSummary(unittest.TestCase):
    def test_explicit_trades_and_positions(self):
        store = mock.Mock()
        store.load_trades.side_effect = AssertionError("state store must not be used")
        with (
            mock.patch.object(ds, "_get_state_store", return_value=store),
            mock.patch.object(ds, "_load_json", side_effect=AssertionError("file read must not be used")),
        ):
            out = ds._pnl_attribution_summary(trades=SAMPLE_TRADES, positions=SAMPLE_POSITIONS)
        store.load_trades.assert_not_called()
        self.assertGreater(out["realized_usd"], 0)
        self.assertGreater(out["unrealized_usd"], 0)
        self.assertAlmostEqual(out["realized_usd"], 12.0)
        self.assertAlmostEqual(out["unrealized_usd"], 5.0)
        self.assertAlmostEqual(out["total_usd"], 17.0)

    def test_default_args_like_dashboard_route(self):
        # Route lambdas pass no arguments: trades come from the state store and
        # positions from operator state. Stub both sources.
        store = mock.Mock()
        store.load_trades.return_value = SAMPLE_TRADES
        operator_state = {"positions": SAMPLE_POSITIONS}
        with (
            mock.patch.object(ds, "_get_state_store", return_value=store),
            mock.patch.object(ds, "_load_json", return_value=operator_state),
        ):
            out = ds._pnl_attribution_summary()
        store.load_trades.assert_called_once_with(limit=200)
        self.assertGreater(out["realized_usd"], 0)
        self.assertGreater(out["unrealized_usd"], 0)
        self.assertAlmostEqual(out["total_usd"], 17.0)


if __name__ == "__main__":
    unittest.main()
