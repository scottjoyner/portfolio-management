"""Hermetic unit tests for the dependency-free quality_c indicator helpers.

The module is loaded by file path so importing it does not run the strategy
package's registry side effects. No data files, network or credentials needed.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

_MODULE_PATH = (
    Path(__file__).resolve().parents[1]
    / "trading_system"
    / "strategies"
    / "quality_c"
    / "indicators.py"
)
_spec = importlib.util.spec_from_file_location("quality_c_indicators_pure", _MODULE_PATH)
indicators = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(indicators)


def test_sma_uses_last_window_and_handles_warmup():
    assert indicators.sma([1, 2, 3, 4], 2) == pytest.approx(3.5)
    assert indicators.sma([1, 2], 3) is None


def test_stdev_is_population_and_empty_is_zero():
    assert indicators.stdev([1, 2, 3, 4], 2.5) == pytest.approx(1.118033988749895)
    assert indicators.stdev([], 0.0) == 0.0


def test_ema_last_seeds_with_sma_then_recurses():
    # seed = 2, k = 0.5 -> 3, 4, 5
    assert indicators.ema_last([1, 2, 3, 4, 5, 6], 3) == pytest.approx(5.0)
    assert indicators.ema_last([1, 2], 3) is None


def test_rsi_bounds_and_warmup():
    assert indicators.rsi([1, 2, 3, 4, 5, 6], 5) == 100.0
    assert indicators.rsi([6, 5, 4, 3, 2, 1], 5) == 0.0
    assert indicators.rsi([1, 2, 3], 5) is None


def test_atr_uses_true_range_over_last_period():
    closes = [10, 11, 12, 13, 14, 15]
    highs = [c + 1 for c in closes]
    lows = [c - 1 for c in closes]
    assert indicators.atr(highs, lows, closes, 3) == pytest.approx(2.0)
    assert indicators.atr(highs, lows, closes[:2], 3) is None


def test_stochastic_handles_flat_and_computes_slow_d():
    assert indicators.stochastic([10, 10, 10], [10, 10, 10], [10, 10, 10], 3, 2) == (
        50.0,
        None,
    )
    closes = [8, 9, 10, 11]
    highs = [9, 10, 11, 12]
    lows = [7, 8, 9, 10]
    k, d = indicators.stochastic(closes, highs, lows, 3, 2)
    assert k == pytest.approx(75.0)
    assert d == pytest.approx(75.0)


def test_bollinger_bands_are_mean_plus_minus_one_sigma():
    mean, upper, lower = indicators.bollinger([1, 2, 3, 4], 4, 1.0)
    assert mean == pytest.approx(2.5)
    assert upper == pytest.approx(3.618033988749895)
    assert lower == pytest.approx(1.381966011250105)
    assert indicators.bollinger([1], 4, 1.0) == (None, None, None)


def test_keltner_bands_use_ema_mid_and_atr_width():
    closes = [10, 11, 12, 13, 14, 15]
    highs = [c + 1 for c in closes]
    lows = [c - 1 for c in closes]
    assert indicators.keltner(highs, lows, closes, 3, 2.0) == (
        pytest.approx(14.0),
        pytest.approx(18.0),
        pytest.approx(10.0),
    )


def test_adx_detects_trend_and_returns_none_on_flat_or_warmup():
    closes = [10, 11, 12, 13, 14, 15, 16, 17]
    highs = [c + 0.5 for c in closes]
    lows = [c - 0.5 for c in closes]
    assert indicators.adx(highs, lows, closes, 3) == pytest.approx(100.0, abs=1e-6)
    assert indicators.adx(highs, lows, closes, 3) is not None
    flat = [10.0] * 10
    assert indicators.adx(flat, flat, flat, 3) is None
    assert indicators.adx(highs[:3], lows[:3], closes[:3], 3) is None
