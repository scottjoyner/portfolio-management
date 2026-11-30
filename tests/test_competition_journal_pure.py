"""Hermetic, exact-value tests for the pure trade-journal helpers in
``scripts/competition_scoreboard.py``.

Earlier test bursts covered the quality indicators, MTF/portfolio correlation,
ensemble, risk math/parity, slippage, execution state machine, notifications,
paper ledger, approval TTL, confidence, order limits, signal aggregation, quote
staleness, execution cost and exposure gating -- plus a high-level ``build_state``
test for this module. The small helpers that *format the trade journal* were
never pinned directly:

* ``_num`` / ``_timestamp`` coerce in-memory scalar values;
* ``_post_epoch_trades`` filters a trade journal by its timestamp;
* ``_round_trip_stats`` turns journal rows into exact round-trip statistics;
* ``_position_unrealized`` marks open lots (long/short, funding-adjusted);
* ``_drawdown_pct`` reduces an in-memory equity curve to a drawdown.

All are deterministic functions of their arguments: no clock, network,
credentials, data files or operator state is read on import or in these tests.
Every assertion pins an exact number/string (including ``None`` and ``inf``), so
the suite doubles as executable documentation of the journal semantics.
"""

from __future__ import annotations

import pytest

from scripts.competition_scoreboard import (
    _drawdown_pct,
    _num,
    _position_unrealized,
    _post_epoch_trades,
    _round_trip_stats,
    _timestamp,
)

pytestmark = pytest.mark.network_block


# --- scalar coercion -------------------------------------------------------


def test_num_exact_coercion_and_nonfinite_defaults():
    assert _num("3.5") == 3.5
    assert _num(7) == 7.0
    assert _num(True) == 1.0
    assert _num(None) == 0.0
    assert _num("not-a-number") == 0.0
    assert _num(float("nan")) == 0.0
    assert _num(float("inf"), None) is None
    assert _num("bad", None) is None
    assert _num(0, None) == 0.0  # zero is finite, so it is kept, not defaulted


def test_timestamp_exact_numeric_and_iso_conversion():
    assert _timestamp(1767225600) == 1767225600.0
    assert _timestamp("1767225600.5") == 1767225600.5
    # tz-aware ISO strings are timezone-independent; "Z" is normalised to +00:00.
    assert _timestamp("2026-01-01T00:00:00+00:00") == 1767225600.0
    assert _timestamp("2026-01-01T00:00:00Z") == 1767225600.0
    assert _timestamp("not-a-date") is None
    assert _timestamp("") is None
    assert _timestamp(None) is None


# --- journal filtering -----------------------------------------------------


def test_post_epoch_trades_exact_boundary_and_shape():
    trades = [
        {"ts": 100.0, "id": "at-start"},      # inclusive boundary
        {"ts": 99.999, "id": "before"},
        {"created_at": 150.0, "id": "via-created-at"},
        {"timestamp": 200.0, "id": "via-timestamp"},
        {"ts": "bad", "id": "unparseable"},
        {"id": "no-ts"},
        "not-a-dict",
    ]
    assert [t["id"] for t in _post_epoch_trades(trades, 100.0)] == [
        "at-start", "via-created-at", "via-timestamp",
    ]
    assert _post_epoch_trades([], 0) == []


# --- round-trip journal statistics ----------------------------------------


def test_round_trip_stats_exact_wins_losses_breakeven_and_fees():
    trades = [
        {"pnl": 10.0, "commission": 1.0},   # win, commission 1
        {"pnl": -4.0, "fee": 2.0},           # loss, falls back to fee 2
        {"pnl": 0.0},                        # breakeven
        {"other": 99.0},                     # no pnl key -> not counted
        "not-a-dict",                        # ignored entirely
    ]
    assert _round_trip_stats(trades, ("pnl",)) == {
        "round_trips": 3,
        "wins": 1,
        "losses": 1,
        "breakeven": 1,
        "win_rate": 0.333333,
        "profit_factor": 2.5,
        "avg_win_usd": 10.0,
        "avg_loss_usd": 4.0,
        "fees_from_trades_usd": 3.0,
    }


def test_round_trip_stats_exact_key_precedence_and_degenerate_cases():
    row = {"pnl": 1.0, "realized_pnl": 7.0, "pnl_usd": 99.0}
    # The first pnl key *present in the row* wins, not the first in the tuple
    # that merely has a value.
    assert _round_trip_stats([row], ("pnl", "realized_pnl"))["avg_win_usd"] == 1.0
    assert _round_trip_stats([row], ("realized_pnl", "pnl"))["avg_win_usd"] == 7.0
    # A present-but-unparseable pnl is skipped; non-numeric fees contribute 0.
    assert _round_trip_stats([{"pnl": "bad", "commission": "x"}], ("pnl",)) == {
        "round_trips": 0, "wins": 0, "losses": 0, "breakeven": 0,
        "win_rate": None, "profit_factor": None, "avg_win_usd": None,
        "avg_loss_usd": None, "fees_from_trades_usd": 0.0,
    }
    # Wins with zero losses report an infinite profit factor, not None.
    assert _round_trip_stats([{"pnl": 5.0}], ("pnl",))["profit_factor"] == float("inf")
    # Losses with no wins report a zero profit factor.
    assert _round_trip_stats([{"pnl": -5.0}], ("pnl",))["profit_factor"] == 0.0


# --- open-lot (position) marking ------------------------------------------


def test_position_unrealized_exact_long_short_and_funding():
    # LONG: (mark - entry) * qty
    assert _position_unrealized({
        "entry_price": 100.0, "qty": 2.0, "mark_price": 110.0,
    }) == (20.0, True)
    # SHORT / SELL invert the sign; field aliases are accepted.
    assert _position_unrealized({
        "entry_price": 100.0, "quantity": 2.0, "current_price": 90.0,
        "side": "SHORT",
    }) == (20.0, True)
    assert _position_unrealized({
        "entry_price": 100.0, "base": 2.0, "last_price": 90.0,
        "side": "SELL", "cum_funding": 1.5,
    }) == (18.5, True)
    assert _position_unrealized({
        "entry_price": 100.0, "qty": 1.0, "mark_price": 99.0,
    }) == (-1.0, True)


def test_position_unrealized_exact_incomplete_lots():
    assert _position_unrealized({"entry_price": 100.0}) == (0.0, False)
    assert _position_unrealized({}) == (0.0, False)
    # A zero-size lot is still a well-formed mark.
    assert _position_unrealized({
        "entry_price": 100.0, "qty": 0.0, "mark_price": 105.0,
    }) == (0.0, True)


# --- equity-curve drawdown -------------------------------------------------


def test_drawdown_pct_exact_curve_peak_and_recorded_peak():
    assert _drawdown_pct([100.0, 120.0, 90.0], 90.0) == 25.0
    # The live value can dominate when the curve itself never dipped.
    assert _drawdown_pct([100.0, 120.0, 130.0], 110.0) == 15.3846
    # Otherwise the curve's own worst drawdown wins (25 > the 8.3333 live dip).
    assert _drawdown_pct([100.0, 120.0, 90.0], 110.0) == 25.0
    assert _drawdown_pct([100.0, "bad", 80.0], 80.0) == 20.0
    # With no curve, a supplied recorded peak still gates the live value.
    assert _drawdown_pct([], 50.0, recorded_peak=100.0) == 50.0
    assert _drawdown_pct([], 50.0) == 0.0
