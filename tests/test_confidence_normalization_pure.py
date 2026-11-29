"""Hermetic exact-value tests for the pure signal-confidence normalization
helpers in ``rust_core/__init__.py``.

``confidence_default_weight_py``, ``confidence_weight_from_bt_py`` and
``confidence_aggregate_py`` are the deterministic Python fallback that keep
signal scoring alive when the optional compiled Rust extension is absent.
They were not covered by the earlier quality_c / hermes_mtf / hermes_portfolio
/ ensemble / risk / risk-parity / slippage / state-machine / notifications /
paper-ledger / approval-TTL test bursts.

The module is loaded by file path under a stand-alone name (no package
context), which deterministically forces the ``except ImportError`` fallback
branch: the relative ``from .rust_core import *`` cannot resolve. No compiled
extension, network, file I/O or credential path is touched -- every result
below depends only on the literal inputs.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

_MODULE_PATH = Path(__file__).resolve().parents[1] / "rust_core" / "__init__.py"


@pytest.fixture(scope="module")
def conf():
    """Load rust_core/__init__.py so its pure Python fallback is guaranteed."""
    spec = importlib.util.spec_from_file_location("rust_core_pure_conf", _MODULE_PATH)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    assert mod.RUST_CORE_AVAILABLE is False
    assert callable(mod.confidence_default_weight_py)
    assert callable(mod.confidence_weight_from_bt_py)
    assert callable(mod.confidence_aggregate_py)
    return mod


# ---------------------------------------------------------------------------
# confidence_default_weight_py
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "strategy, expected",
    [
        ("ema_cross", 0.6),
        ("macd", 0.6),
        ("hma", 0.6),
        ("aroon", 0.6),
        ("adx", 0.6),
        ("psar", 0.4),
        ("rsi_revert", 0.4),
        ("zscore_revert", 0.4),
        ("unknown_strategy", 0.5),
        ("", 0.5),
    ],
)
def test_default_weight_lookup(conf, strategy, expected):
    result = conf.confidence_default_weight_py(strategy)
    assert type(result) is float
    assert result == expected


@pytest.mark.parametrize("strategy", [None, 123, 0, 1.5, True, [], {}])
def test_default_weight_coerces_to_string_and_defaults(conf, strategy):
    # Non-string inputs are str()-coerced; none match a known key -> 0.5.
    assert conf.confidence_default_weight_py(strategy) == 0.5


# ---------------------------------------------------------------------------
# confidence_weight_from_bt_py
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "win_rate, sharpe, expected",
    [
        (0.0, 0.0, 0.3),
        (0.7, 1.0, 0.88),          # 0.3 + 0.28 + 0.30
        (0.5, 0.5, 0.65),          # 0.3 + 0.20 + 0.15
        (1.0, 1.0, 1.0),
        (0.2, 1.0, 0.68),
        (2.0, 5.0, 1.0),           # upper clamp
        (-1.0, -1.0, 0.0),         # lower clamp
        ("0.5", "0.5", 0.65),      # coerced from strings
    ],
)
def test_bt_weight_formula_and_clamping(conf, win_rate, sharpe, expected):
    result = conf.confidence_weight_from_bt_py(win_rate, sharpe)
    assert type(result) is float
    assert result == pytest.approx(expected)


def test_bt_weight_never_leaves_unit_interval(conf):
    for win_rate, sharpe in [(-99, -99), (99, 99), (0, 99), (99, 0)]:
        result = conf.confidence_weight_from_bt_py(win_rate, sharpe)
        assert 0.0 <= result <= 1.0


# ---------------------------------------------------------------------------
# confidence_aggregate_py -- result shape and direction handling
# ---------------------------------------------------------------------------

def test_single_signal_exact_tuple(conf):
    rows = conf.confidence_aggregate_py(
        [("ema_cross", "BUY", 0.8, "r1")], "crypto", "USD", {}
    )
    assert rows == [
        ("USD", "BUY", 0.8, 0.8, 1, 12, 1, ["ema_cross"], "r1", "crypto")
    ]


def test_empty_signals_returns_empty_list(conf):
    assert conf.confidence_aggregate_py([], "crypto", "USD", {}) == []


def test_only_buy_sell_directions_are_kept_and_case_normalized(conf):
    rows = conf.confidence_aggregate_py(
        [
            ("ema_cross", "hold", 0.99, "ignore"),
            ("macd", "buy", 0.6, "lower"),
            ("rsi_revert", "SELL", 0.5, "upper"),
            ("adx", " Buy ", 0.9, "padded"),  # whitespace survives .upper()
        ],
        "crypto", "USD", {},
    )
    assert [(row[1], row[8]) for row in rows] == [("BUY", "lower"), ("SELL", "upper")]
    assert all(row[2] != 0.99 for row in rows)


def test_results_sorted_by_confidence_descending(conf):
    rows = conf.confidence_aggregate_py(
        [("ema_cross", "BUY", 0.5, "b"), ("rsi_revert", "SELL", 0.9, "s")],
        "crypto", "EUR", {},
    )
    assert [row[1] for row in rows] == ["SELL", "BUY"]
    assert [row[2] for row in rows] == [0.9, 0.5]


# ---------------------------------------------------------------------------
# confidence_aggregate_py -- weighting, group boost, count boost
# ---------------------------------------------------------------------------

def test_two_independent_groups_get_ten_percent_agreement_boost(conf):
    rows = conf.confidence_aggregate_py(
        [("ema_cross", "BUY", 0.8, "r1"), ("rsi_revert", "BUY", 0.6, "r2")],
        "crypto", "USD", {},
    )
    # raw = (0.8 + 0.6) / 2 = 0.7; 2 groups -> *1.1 -> 0.77
    assert rows == [
        ("USD", "BUY", 0.77, 0.7, 2, 12, 2, ["ema_cross", "rsi_revert"], "r1", "crypto")
    ]


def test_unknown_strategy_has_no_group_and_is_halved(conf):
    rows = conf.confidence_aggregate_py(
        [("unknown_strat", "BUY", 0.8, "r")], "crypto", "USD", {}
    )
    assert rows == [
        ("USD", "BUY", 0.4, 0.8, 0, 12, 1, ["unknown_strat"], "r", "crypto")
    ]


def test_same_group_twice_does_not_get_agreement_boost(conf):
    rows = conf.confidence_aggregate_py(
        [("ema_cross", "BUY", 0.8, "a"), ("macd", "BUY", 0.6, "b")],
        "crypto", "USD", {},
    )
    assert rows[0][2] == 0.7          # raw only, no boost
    assert rows[0][4] == 1            # one group
    assert rows[0][6] == 2            # two strategies


def test_three_strategies_get_five_percent_count_boost(conf):
    rows = conf.confidence_aggregate_py(
        [
            ("ema_cross", "BUY", 0.8, "a"),
            ("macd", "BUY", 0.7, "b"),
            ("hma", "BUY", 0.6, "c"),
        ],
        "crypto", "USD", {},
    )
    # raw = 0.7; one group (trend); 3 strategies -> *1.05 -> 0.735
    assert rows[0][2] == pytest.approx(0.735)
    assert rows[0][3] == pytest.approx(0.7)
    assert rows[0][4] == 1
    assert rows[0][6] == 3


def test_five_strategies_across_four_groups_clamp_to_one(conf):
    rows = conf.confidence_aggregate_py(
        [
            ("ema_cross", "BUY", 1.0, "a"),
            ("macd", "BUY", 1.0, "b"),
            ("rsi_revert", "BUY", 1.0, "c"),
            ("boll_break", "BUY", 1.0, "d"),
            ("vol_mom", "BUY", 1.0, "e"),
        ],
        "crypto", "USD", {},
    )
    assert rows[0][2] == 1.0          # 1.0 * 1.3 * 1.1 clamped
    assert rows[0][4] == 4            # trend, momentum, volatility, volume
    assert rows[0][6] == 5


def test_bt_weights_drive_the_weighted_average(conf):
    rows = conf.confidence_aggregate_py(
        [("ema_cross", "BUY", 0.8, "a"), ("macd", "BUY", 0.6, "b")],
        "crypto", "USD", {"ema_cross": 0.8, "macd": 0.2},
    )
    # (0.8*0.8 + 0.6*0.2) / 1.0 = 0.76
    assert rows[0][2] == pytest.approx(0.76)
    assert rows[0][3] == pytest.approx(0.76)


def test_negative_weight_is_clamped_to_zero_in_the_average(conf):
    rows = conf.confidence_aggregate_py(
        [("ema_cross", "BUY", 0.8, "a"), ("macd", "BUY", 0.6, "b")],
        "crypto", "USD", {"ema_cross": -1.0, "macd": 0.5},
    )
    # ema_cross contributes 0 weight; raw = (0 + 0.6*0.5) / 0.5 = 0.6
    assert rows[0][2] == pytest.approx(0.6)
    assert rows[0][6] == 2            # still counted as a strategy


def test_zero_total_weight_yields_zero_confidence(conf):
    rows = conf.confidence_aggregate_py(
        [("ema_cross", "BUY", 0.8, "a")], "crypto", "USD", {"ema_cross": 0.0}
    )
    assert rows == [
        ("USD", "BUY", 0.0, 0.0, 1, 12, 1, ["ema_cross"], "a", "crypto")
    ]


# ---------------------------------------------------------------------------
# confidence_aggregate_py -- reason selection, dedup, rounding, coercion
# ---------------------------------------------------------------------------

def test_best_reason_is_from_highest_confidence_signal(conf):
    rows = conf.confidence_aggregate_py(
        [("ema_cross", "BUY", 0.8, "first"), ("macd", "BUY", 0.6, "second")],
        "crypto", "USD", {},
    )
    assert rows[0][8] == "first"


def test_equal_confidence_keeps_first_reason(conf):
    rows = conf.confidence_aggregate_py(
        [("ema_cross", "BUY", 0.8, "first"), ("macd", "BUY", 0.8, "second")],
        "crypto", "USD", {},
    )
    assert rows[0][8] == "first"      # strict '>' means no override on ties


def test_duplicate_strategy_is_deduplicated_but_weighted_twice(conf):
    rows = conf.confidence_aggregate_py(
        [("ema_cross", "BUY", 0.8, "a"), ("ema_cross", "BUY", 0.6, "b")],
        "crypto", "USD", {},
    )
    assert rows == [
        ("USD", "BUY", 0.7, 0.7, 1, 12, 1, ["ema_cross"], "a", "crypto")
    ]


def test_confidence_rounded_to_four_decimals(conf):
    rows = conf.confidence_aggregate_py(
        [("ema_cross", "BUY", 0.333333, "a")], "crypto", "USD", {}
    )
    assert rows[0][2] == 0.3333
    assert rows[0][3] == 0.3333


def test_inputs_are_coerced_to_str_and_float(conf):
    rows = conf.confidence_aggregate_py(
        [(123, "BUY", "0.5", 456)], "crypto", "USD", {}
    )
    # "123" is not in _CONFIDENCE_GROUPS -> 0 groups -> confidence halved.
    assert rows == [
        ("USD", "BUY", 0.25, 0.5, 0, 12, 1, ["123"], "456", "crypto")
    ]
