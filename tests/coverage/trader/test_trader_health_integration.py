"""Integration test: EventTraderV4 paper mode scan exercises health monitor,
alerting, and reconciliation gate without errors."""

import logging
import os
import sys
from unittest.mock import MagicMock

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

# Importing the trader silences logging at module scope; restore the previous
# level so later suites (notably assertLogs-based ones) still see log records.
_disabled = logging.root.manager.disable
try:
    from coinbase.src.run_trader_v4 import EventTraderV4  # noqa: E402
finally:
    logging.disable(_disabled)


def _fake_candles(pids):
    out = {}
    closes = [100.0 + i for i in range(60)]
    for pid in pids:
        rows = []
        for i, c in enumerate(closes):
            rows.append([i, c, c + 0.5, c - 0.5, c, 1.0])
        out[pid] = rows
    return out


def test_run_scan_invokes_health_monitor_alerting_and_recon_gate(monkeypatch):
    # Mocked exchange (coinbase exchange client init).
    monkeypatch.setattr("coinbase.src.run_trader_v4.CBClient", MagicMock())
    monkeypatch.setattr("coinbase.src.cb_client.CBClient", MagicMock(), raising=False)

    trader = EventTraderV4(
        mode="paper",
        products=["BTC-USD", "ETH-USD"],
        dry_run=True,
    )
    # Mocked exchange handle.
    trader._cb_client = MagicMock()

    # Mocked scan lock.
    mock_lock = MagicMock()
    monkeypatch.setattr(trader, "_scan_lock", mock_lock)

    # Spy on the health monitor tick.
    tick_calls = []
    orig_tick = trader._health_monitor.tick

    def tick_spy(portfolio_value, now=None):
        tick_calls.append(portfolio_value)
        return orig_tick(portfolio_value, now=now)

    monkeypatch.setattr(trader._health_monitor, "tick", tick_spy)

    # Spy on alerting (AlertManager.evaluate).
    eval_calls = []
    orig_eval = trader._alert_manager.evaluate

    def eval_spy(state):
        eval_calls.append(state)
        return orig_eval(state)

    monkeypatch.setattr(trader._alert_manager, "evaluate", eval_spy)

    # Spy on the reconciliation gate check.
    gate_calls = []
    orig_check = trader._recon_gate.check

    def check_spy():
        gate_calls.append(True)
        return orig_check()

    monkeypatch.setattr(trader._recon_gate, "check", check_spy)

    # Mocked data / exchange: avoid network.
    trader._portfolio_value = 10000.0
    trader._feed_mgr = None
    monkeypatch.setattr(trader._aggregator, "scan_universe", lambda *a, **k: [])

    import coinbase.src.rest_feed as rest_feed

    monkeypatch.setattr(rest_feed, "fetch_candles_batch_sync", lambda pids, **kw: _fake_candles(pids))

    # Invoke a single scan pass with mocked data.
    trader._run_scan(
        full=False,
        granularity=3600,
        top_n=1,
        min_volume=0,
        product_pairs=[("BTC-USD", "BTC")],
        label="HEALTH INTEGRATION TEST SCAN",
    )

    # Health monitor must have been invoked (top-of-scan + integrated check).
    assert len(tick_calls) >= 2, f"health monitor tick called {len(tick_calls)} times"
    # Reconciliation gate must have been invoked.
    assert len(gate_calls) >= 1, "reconciliation gate not invoked"
    # Alerting must have been invoked (monitor tick drives AlertManager.evaluate).
    assert len(eval_calls) >= 1, "alert manager evaluate not invoked"
    # Mocked scan lock should have been used.
    assert mock_lock.acquire.called
    assert mock_lock.release.called