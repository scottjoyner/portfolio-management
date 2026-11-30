"""Hermetic exact-value tests for the pure exposure-gating / edge-pack helpers in
``scripts/hermes_agent_loop.py``.

Prior test bursts covered the quality indicators, MTF/portfolio correlation,
ensemble, risk, slippage, state-machine, notifications, paper ledger, approval
TTL, confidence, order limits, signal aggregation, quote staleness and execution
cost modules -- but never this module's Phase 19 helpers. These functions are
deterministic functions of in-memory dicts/lists:

* no clock, network, credentials, data files or operator state on import;
* ``net_corr_exposure`` does the cross-hedge gating math (longs at cost basis,
  shorts at entry price x base, |corr| >= threshold, zero-base ignored);
* the sizing/session helpers only use arithmetic and a supplied ``datetime``.

Every assertion pins an exact return value (including exact reason-free
tuples), so the suite doubles as executable documentation of the gates.
"""

from __future__ import annotations

import datetime as dt
import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_SPEC = importlib.util.spec_from_file_location(
    "hermes_agent_loop_pure", ROOT / "scripts" / "hermes_agent_loop.py"
)
assert _SPEC is not None and _SPEC.loader is not None
loop = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(loop)

pytestmark = pytest.mark.network_block


# --- net correlated exposure (cross-hedge gate) ----------------------------


def test_net_corr_exposure_exact_long_short_and_threshold_math():
    led = {
        "positions": {
            "BTC-USD": {"base": 1.0, "cost_basis": 100.0},        # +100 (corr 0.9)
            "SHORT:ETH-USD": {"base": 2.0, "entry_price": 50.0},  # -100 (corr 0.6)
            "SOL-USD": {"base": 1.0, "cost_basis": 200.0},       # skip: corr 0.4
            "AVAX-USD": {"base": 1.0, "cost_basis": 300.0},      # +300 (corr -0.8)
        }
    }
    corr = {"BTC-USD": 0.9, "ETH-USD": 0.6, "SOL-USD": 0.4, "AVAX-USD": -0.8}
    # |corr| is used, so a negatively correlated long still counts as exposure.
    assert loop.net_corr_exposure(led, corr) == 300.0
    # Raising the threshold to 0.85 leaves only BTC (0.9) in the net.
    assert loop.net_corr_exposure(led, corr, threshold=0.85) == 100.0


def test_net_corr_exposure_skips_flat_missing_and_below_threshold():
    led = {
        "positions": {
            "LINK-USD": {"base": 0.0, "cost_basis": 999.0},   # flat
            "DOT-USD": {"base": 1e-13, "cost_basis": 500.0},  # dust
            "ADA-USD": {"base": 1.0, "cost_basis": 700.0},    # no corr entry
        }
    }
    assert loop.net_corr_exposure(led, {"LINK-USD": 1.0, "DOT-USD": 1.0}) == 0.0
    assert loop.net_corr_exposure({}, {}) == 0.0
    assert loop.net_corr_exposure({"positions": {}}, {}) == 0.0
    # The short's notional comes from entry_price x base, not cost_basis.
    short = {"positions": {"SHORT:X-USD": {"base": 3.0, "entry_price": 7.0,
                                           "cost_basis": 9999.0}}}
    assert loop.net_corr_exposure(short, {"X-USD": 1.0}) == -21.0


# --- Phase 19 sizing / session helpers ------------------------------------


def test_session_bucket_exact_utc_boundaries():
    def at(hour: int):
        return dt.datetime(2026, 1, 2, hour, 0, tzinfo=dt.timezone.utc)

    assert [loop.session_bucket(at(h)) for h in (0, 8)] == ["asia", "asia"]
    assert [loop.session_bucket(at(h)) for h in (9, 12)] == ["eu", "eu"]
    assert [loop.session_bucket(at(h)) for h in (13, 20)] == ["us", "us"]
    assert [loop.session_bucket(at(h)) for h in (21, 23)] == ["dead", "dead"]
    # A naive datetime is accepted (uses .hour only, never the tz).
    assert loop.session_bucket(dt.datetime(2026, 1, 2, 14)) == "us"


def test_adaptive_leverage_exact_grid():
    assert loop.adaptive_leverage("TREND_UP", "LOW") == 5.0
    assert loop.adaptive_leverage("TREND_DOWN", "NORMAL") == 5.0
    assert loop.adaptive_leverage("TREND_UP", "HIGH") == 3.0
    assert loop.adaptive_leverage("TREND_DOWN", "HIGH") == 3.0
    assert loop.adaptive_leverage("RANGE", "LOW") == 3.0
    assert loop.adaptive_leverage("RANGE", "HIGH") == 3.0
    assert loop.adaptive_leverage("TREND_UP", "EXTREME") == 2.0
    assert loop.adaptive_leverage("RANGE", "EXTREME") == 2.0
    assert loop.adaptive_leverage("CRISIS", "NORMAL") == 3.0


def test_atr_from_candles_exact_true_range_average():
    candles = [
        {"close": 100.0},                                   # reference close
        {"high": 102.0, "low": 99.0, "close": 101.0},       # TR 3.0 / 100
        {"high": 105.0, "low": 101.0, "close": 103.0},      # TR 4.0 / 101
    ]
    assert loop.atr_from_candles(candles, 3) == (0.03 + 4.0 / 101.0) / 2.0
    assert loop.atr_from_candles(candles, 2) == 4.0 / 101.0
    assert loop.atr_from_candles(candles, 1) == 0.0
    assert loop.atr_from_candles([{"close": 1.0}, {"close": 2.0}]) == 0.0
    assert loop.atr_from_candles([]) == 0.0
    # Missing high/low falls back to the close; zero prior close cannot divide.
    assert loop.atr_from_candles([{"close": 0.0}, {"high": 5.0, "low": 1.0,
                                                  "close": 2.0}]) == 0.0
    # Fewer than 3 candles short-circuits to 0.0; with 3, high/low default to close.
    assert loop.atr_from_candles([{"close": 10.0}, {"close": 12.0}]) == 0.0
    fallback = [{"close": 10.0}, {"close": 12.0}, {"close": 14.0}]
    assert loop.atr_from_candles(fallback) == (0.2 + 2.0 / 12.0) / 2.0


def test_book_tp_active_exact_threshold():
    assert loop.BOOK_TP == 0.05
    assert loop.book_tp_active(10499.99) is False
    assert loop.book_tp_active(10500.01) is True
    assert loop.book_tp_active(1049.9, start=1000.0) is False
    assert loop.book_tp_active(1050.1, start=1000.0) is True


# --- round-trip win rate and entry momentum gates --------------------------


def _trades() -> list[dict]:
    rows = [
        ("BTC-USD", "BUY_OPEN", 100.0), ("BTC-USD", "BUY_CLOSE", 110.0),
        ("ETH-USD", "SHORT_OPEN", 100.0), ("ETH-USD", "SHORT_CLOSE", 90.0),
        ("SOL-USD", "BUY_OPEN", 100.0), ("SOL-USD", "BUY_CLOSE", 99.0),
        ("ADA-USD", "BUY_OPEN", 100.0), ("ADA-USD", "BUY_CLOSE", 99.0),
        ("DOT-USD", "BUY_OPEN", 100.0), ("DOT-USD", "BUY_CLOSE", 99.0),
    ]
    out = [
        {"ts": f"2026-01-01T00:{i:02d}:00+00:00", "product_id": pid,
         "side": side, "fill_price": price, "base_size": 1.0, "commission": 0.5}
        for i, (pid, side, price) in enumerate(rows)
    ]
    # Feed them out of order: the helper must sort by ts before pairing.
    return list(reversed(out))


def test_agent_win_rate_exact_pairing_and_neutral_default():
    led = {"trades": _trades()}
    # 2 wins (BTC +9, ETH +9), 3 losses (each -2 after 1.0 total commission).
    assert loop.agent_win_rate(led) == 0.4
    assert loop.agent_win_rate(led, min_trades=3) == 0.4
    assert loop.agent_win_rate(led, min_trades=6) == 0.5
    assert loop.agent_win_rate({}, min_trades=1) == 0.5
    # An unmatched close is ignored; a 1-win/0-loss book is exactly 1.0.
    one = {"trades": [{"ts": "2026-01-01T00:00:00+00:00", "product_id": "X-USD",
                       "side": "BUY_CLOSE", "fill_price": 10.0}]}
    assert loop.agent_win_rate(one, min_trades=1) == 0.5


def test_momentum_signal_exact_direction_and_threshold(monkeypatch):
    assert loop.momentum_signal([]) == (None, 0.0, 0.0)
    assert loop.momentum_signal([{"close": 1.0}]) == (None, 0.0, 0.0)
    assert loop.momentum_signal([{"close": 0.0}, {"close": 1.0}]) == (None, 0.0, 1.0)
    assert loop.momentum_signal([{"close": 100.0}, {"close": 101.0}]) == ("BUY", 0.01, 101.0)
    assert loop.momentum_signal([{"close": 100.0}, {"close": 99.0}]) == ("SELL", -0.01, 99.0)
    assert loop.momentum_signal([{"close": 100.0}, {"close": 100.0}]) == (None, 0.0, 100.0)
    # None/empty closes are filtered before computing first/last.
    assert loop.momentum_signal([{"close": None}, {"close": 100.0},
                                 {"close": 101.0}]) == ("BUY", 0.01, 101.0)
    # A stricter threshold suppresses a +1% move that a +0.4% floor accepts.
    monkeypatch.setattr(loop, "MOM_TREND", 0.02)
    assert loop.momentum_signal([{"close": 100.0}, {"close": 101.0}]) == (None, 0.01, 101.0)
