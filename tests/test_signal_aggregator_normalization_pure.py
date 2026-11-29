"""Hermetic exact-value tests for the pure signal-aggregator normalization
helpers in ``trading_system/core/signal_aggregator.py``.

``SignalAggregator._compute_unified`` / ``_backtest_quality`` and the
``UnifiedSignal.priority`` / ``.direction`` / ``.short_report`` properties are
deterministic functions of their inputs: no clock, no filesystem, no network,
no credentials, and no module-level state is read. They were not covered by the
earlier ensemble (a *different* ``ensemble.py``), risk, slippage, confidence,
state-machine or notification test bursts.

The aggregator is built with ``__new__`` so ``__init__`` never calls
``_ensure_rust()`` or spawns a ``ThreadPoolExecutor`` -- the two methods under
test only use ``self._backtest_quality``, which is itself pure. Backtest
verdicts are tiny ``SimpleNamespace`` stubs, so no compiled extension, data
file or native strategy is involved. Every assertion pins an exact value and
therefore documents the normalization contract.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from trading_system.core.signal_aggregator import SignalAggregator, UnifiedSignal


@pytest.fixture(scope="module")
def agg():
    """Bare aggregator: no rust probe, no thread pool, no I/O."""
    return SignalAggregator.__new__(SignalAggregator)


def _verdict(**overrides):
    """Minimal BacktestVerdict-shaped stub (attributes, not dict keys)."""
    fields = dict(
        passed=True,
        total_trades=10,
        win_rate=0.6,
        sharpe_ratio=0.5,
        profit_factor=1.5,
    )
    fields.update(overrides)
    return SimpleNamespace(**fields)


def _signal(**overrides):
    fields = dict(
        product_id="BTC-USD",
        base="BTC",
        price=100.0,
        unified_score=0.5,
        consensus_score=0.5,
        backtest_quality=0.0,
        trend_score=0.0,
        conviction=1.0,
        active_buys=1,
        active_sells=0,
        total_signals=1,
    )
    fields.update(overrides)
    return UnifiedSignal(**fields)


def _unified(agg, buys, sells, trend=0.0, bt=None):
    return agg._compute_unified(
        "BTC-USD", "BTC", 100.0, buys, sells, bt or {}, trend
    )


# ---------------------------------------------------------------------------
# _compute_unified: weighted consensus normalization
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "buys, sells, exp_cons, exp_conv, exp_unified, exp_top, exp_bt",
    [
        # consensus = (sum(buy conf) - sum(sell conf)) / n_signals
        ([("ema", 1.0), ("macd", 0.8)], [], 0.9, 1.0, 0.585, ["ema", "macd"], 2),
        # balanced confidence -> neutral consensus, zero conviction
        ([("ema", 0.9)], [("rsi", 0.9)], 0.0, 0.0, 0.0, ["ema", "rsi"], 2),
        # all-sell side -> negative consensus and sell-side conviction
        ([], [("rsi", 0.6), ("zscore", 0.2)], -0.4, 1.0, -0.26, ["rsi", "zscore"], 2),
        # no signals -> all zero, no strategies
        ([], [], 0.0, 0.0, 0.0, [], 0),
    ],
)
def test_consensus_normalization_exact(
    agg, buys, sells, exp_cons, exp_conv, exp_unified, exp_top, exp_bt
):
    s = _unified(agg, buys, sells)
    assert s.consensus_score == pytest.approx(exp_cons)
    assert s.conviction == pytest.approx(exp_conv)
    assert s.unified_score == pytest.approx(exp_unified)
    assert s.top_strategies == exp_top
    assert s.active_buys == sum(1 for _ in buys)
    assert s.active_sells == sum(1 for _ in sells)
    assert s.total_signals == exp_bt
    assert s.backtest_quality == 0.0
    assert s.product_id == "BTC-USD"
    assert s.base == "BTC"
    assert s.price == 100.0


@pytest.mark.parametrize(
    "buys, sells, exp_cons, exp_unified",
    [
        ([("ema", 2.0)], [], 1.0, 0.65),      # +2.0 clamped to +1.0
        ([], [("rsi", 2.0)], -1.0, -0.65),    # -2.0 clamped to -1.0
        ([("ema", -1.0)], [], -1.0, -0.5),    # negative buy confidence -> sell consensus, no conviction
    ],
)
def test_consensus_is_clamped_to_unit_interval(agg, buys, sells, exp_cons, exp_unified):
    s = _unified(agg, buys, sells)
    assert -1.0 <= s.consensus_score <= 1.0
    assert -1.0 <= s.unified_score <= 1.0
    assert s.consensus_score == pytest.approx(exp_cons)
    assert s.unified_score == pytest.approx(exp_unified)


@pytest.mark.parametrize(
    "trend, exp_unified",
    [
        (0.0, 0.65),   # trend_mult = 1.0
        (0.5, 0.78),   # trend_mult = 1 + 0.5*0.4 = 1.2
        (-1.0, 0.91),  # abs(trend)=1 -> 1.4, still below +1.0 clamp
    ],
)
def test_trend_magnitude_scales_unified(agg, trend, exp_unified):
    s = _unified(agg, [("ema", 1.0)], [], trend=trend)
    assert s.unified_score == pytest.approx(exp_unified)
    assert s.trend_score == trend


def test_backtest_quality_feeds_quality_multiplier(agg):
    """q = wr * clamp(sh/0.5) * clamp(pf/1.5); average across passing strats."""
    bt = {
        "ema": _verdict(win_rate=0.6),   # q = 0.6
        "macd": _verdict(win_rate=0.2),  # q = 0.2
    }
    s = _unified(agg, [("ema", 0.5), ("macd", 0.5)], [], bt=bt)
    assert s.backtest_quality == pytest.approx(0.4)
    # quality_mult = 0.5 + 0.4*0.5 = 0.7; conviction_boost = 1.3
    assert s.unified_score == pytest.approx(0.5 * 0.7 * 1.0 * 1.3)
    assert s.top_strategies == ["ema", "macd"]


# ---------------------------------------------------------------------------
# _backtest_quality: fail-closed filters and exact quality score
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "verdicts, expected",
    [
        ([_verdict()], 0.6),                                   # 0.6 * 1.0 * 1.0
        ([_verdict(win_rate=0.8, sharpe_ratio=0.25, profit_factor=0.75)], 0.2),
        ([_verdict(sharpe_ratio=-1.0, profit_factor=-1.0)], 0.0),  # both clamped
        ([_verdict(total_trades=4)], 0.0),                     # < 5 trades skipped
        ([_verdict(passed=False)], 0.0),                       # failed verdict skipped
        ([], 0.0),                                             # no verdicts
    ],
)
def test_backtest_quality_exact(agg, verdicts, expected):
    bt = {f"s{i}": v for i, v in enumerate(verdicts)}
    signals = [(name, 1.0) for name in bt]
    assert agg._backtest_quality(bt, signals) == pytest.approx(expected)


def test_backtest_quality_missing_verdict_is_ignored(agg):
    bt = {"ema": _verdict()}
    assert agg._backtest_quality(bt, [("ema", 1.0), ("unknown", 1.0)]) == pytest.approx(0.6)


def test_backtest_quality_averages_passing_verdicts(agg):
    bt = {
        "ema": _verdict(win_rate=0.6),
        "macd": _verdict(win_rate=0.2),
        "rsi": _verdict(passed=False),
    }
    signals = [(n, 1.0) for n in bt]
    assert agg._backtest_quality(bt, signals) == pytest.approx(0.4)


# ---------------------------------------------------------------------------
# UnifiedSignal properties
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "unified, conviction, quality, expected",
    [
        (0.5, 1.0, 0.0, 0.25),     # 0.5 * 1.0 * 0.5
        (-0.5, 0.5, 1.0, 0.375),   # abs -> 0.5 * 0.75 * 1.0
        (0.0, 1.0, 1.0, 0.0),      # zero score -> zero priority
        (1.0, 0.0, 0.0, 0.25),     # 1.0 * 0.5 * 0.5
    ],
)
def test_priority_is_nonnegative_exact(unified, conviction, quality, expected):
    s = _signal(
        unified_score=unified,
        conviction=conviction,
        backtest_quality=quality,
    )
    assert s.priority == pytest.approx(expected)
    assert s.priority >= 0.0


@pytest.mark.parametrize(
    "unified, expected",
    [
        (0.16, "BUY"),
        (0.15, "HOLD"),   # threshold itself is not strictly greater
        (0.14, "HOLD"),
        (0.0, "HOLD"),
        (-0.14, "HOLD"),
        (-0.15, "HOLD"),
        (-0.16, "SELL"),
        (1.0, "BUY"),
        (-1.0, "SELL"),
    ],
)
def test_direction_thresholds_exact(unified, expected):
    assert _signal(unified_score=unified).direction == expected


def test_short_report_is_exact():
    s = _signal(
        unified_score=0.5,
        conviction=1.0,
        active_buys=2,
        active_sells=0,
        total_signals=2,
        top_strategies=["ema", "macd"],
    )
    assert s.short_report() == (
        "BTC-USD      BUY  score=+0.50 buys=2 sells=0 "
        "conv=100% bt=0.00 trend=+0.00 top=ema,macd"
    )


# ---------------------------------------------------------------------------
# top_n: slicing only, no re-sorting
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("n, expected", [(0, []), (1, ["a"]), (2, ["a", "b"]), (5, ["a", "b", "c"])])
def test_top_n_is_plain_slice(agg, n, expected):
    results = [_signal(product_id=x) for x in ("a", "b", "c")]
    assert [r.product_id for r in agg.top_n(results, n)] == expected
