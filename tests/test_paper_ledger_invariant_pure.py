"""Hermetic, exact-value tests for the pure paper-ledger cash invariant.

Targets ``paper_ledger.py``, which was not part of the earlier quality_c /
hermes_mtf / hermes_portfolio / ensemble / risk-math / risk-parity / slippage /
execution-state-machine / notification-formatting bursts. The module imports
only ``math`` and ``typing``: every helper reads its in-memory dict argument and
returns numbers or strings. No socket, credential, clock, data file or operator
state is touched, and every assertion pins an exact number, message or string
rather than a broad inequality.

Every test is marked ``network_block`` so a forgotten I/O dependency fails fast.
"""

from __future__ import annotations

import math

import pytest

import paper_ledger
from paper_ledger import (
    PaperLedgerError,
    ReconciliationError,
    TOLERANCE,
    _core_cost,
    _number,
    describe,
    formula_components,
    soft_difference,
)


pytestmark = pytest.mark.network_block


def _state(cash: float = 9000.0) -> dict:
    """A fully-populated, arithmetic-friendly in-memory ledger state."""
    return {
        "paper_starting_capital": 10_000.0,
        "paper_cash": cash,
        "paper_realized_pnl": 125.0,
        "paper_core_realized_pnl": 30.0,
        "paper_positions": [
            {
                "product_id": "BTC-USD",
                "entry_notional": 4_000.0,
                "leverage": 2.0,
                "fees_paid": 4.0,
                "cum_funding": 1.5,
            },
            {
                "product_id": "ETH-USD",
                "entry_notional": 1_000.0,
                "leverage": 4.0,
                "fees_paid": 2.0,
                "cum_funding": -0.5,
            },
        ],
        "core_holdings": [
            {"product_id": "BTC-USD", "total_cost": 500.0},
            {"product_id": "ETH-USD", "total_cost": 250.0},
        ],
    }


# ---------------------------------------------------------------------------
# formula_components -- exact arithmetic
# ---------------------------------------------------------------------------

def test_formula_components_full_state_exact():
    components = formula_components(_state())
    assert components == {
        "paper_starting_capital": 10_000.0,
        "paper_realized_pnl": 125.0,
        "paper_core_realized_pnl": 30.0,
        "open_margin": 2_250.0,          # 4000/2 + 1000/4
        "open_entry_fees": 6.0,          # 4 + 2
        "open_funding": 1.0,             # 1.5 + (-0.5)
        "core_cost": 750.0,              # 500 + 250
        "expected_cash": 7_148.0,
        "input_cash": 9_000.0,
        "difference": 1_852.0,
    }


def test_formula_components_balanced_state_has_zero_difference():
    components = formula_components(_state(cash=7_148.0))
    assert components["difference"] == 0.0


def test_formula_components_absent_core_fields_are_zero():
    state = {
        "paper_starting_capital": 1_000.0,
        "paper_cash": 948.0,
        "paper_realized_pnl": 0.0,
        "paper_positions": [
            {
                "product_id": "BTC-USD",
                "entry_notional": 100.0,
                "leverage": 2.0,
                "fees_paid": 1.5,
                "cum_funding": 0.5,
            }
        ],
    }
    components = formula_components(state)
    assert components["paper_core_realized_pnl"] == 0.0
    assert components["core_cost"] == 0.0
    # 1000 - 50 - 1.5 - 0.5 = 948
    assert components["expected_cash"] == 948.0
    assert components["difference"] == 0.0


def test_formula_components_null_core_realized_is_zero():
    state = _state()
    state["paper_core_realized_pnl"] = None
    components = formula_components(state)
    assert components["paper_core_realized_pnl"] == 0.0
    assert components["expected_cash"] == 7_118.0
    assert components["difference"] == 1_882.0


def test_formula_components_empty_core_holdings_cost_zero():
    state = _state()
    state["core_holdings"] = []
    components = formula_components(state)
    assert components["core_cost"] == 0.0
    assert components["expected_cash"] == 7_898.0


def test_formula_components_empty_positions_are_zero():
    state = _state()
    state["paper_positions"] = []
    state["core_holdings"] = []
    state["paper_core_realized_pnl"] = 0.0
    components = formula_components(state)
    assert components["open_margin"] == 0.0
    assert components["open_entry_fees"] == 0.0
    assert components["open_funding"] == 0.0
    assert components["expected_cash"] == 10_125.0
    assert components["difference"] == -1_125.0


# ---------------------------------------------------------------------------
# _number -- strict JSON-number validation
# ---------------------------------------------------------------------------

def test_number_coerces_int_and_float_to_float():
    assert _number(3, "field") == 3.0
    assert isinstance(_number(3, "field"), float)
    assert _number(-2.5, "field") == -2.5
    assert _number(0, "field") == 0.0


def test_number_rejects_bool():
    with pytest.raises(PaperLedgerError, match="field must be a JSON number"):
        _number(True, "field")
    with pytest.raises(PaperLedgerError, match="field must be a JSON number"):
        _number(False, "field")


def test_number_rejects_strings_and_none():
    for bad in ("3", "", None, [], {}):
        with pytest.raises(PaperLedgerError, match="field must be a JSON number"):
            _number(bad, "field")


def test_number_rejects_non_finite():
    for bad in (math.nan, math.inf, -math.inf):
        with pytest.raises(PaperLedgerError, match="field must be finite"):
            _number(bad, "field")


def test_number_positive_guard():
    assert _number(1, "field", positive=True) == 1.0
    for bad in (0, -1, -0.5):
        with pytest.raises(PaperLedgerError, match="field must be greater than zero"):
            _number(bad, "field", positive=True)


# ---------------------------------------------------------------------------
# _core_cost -- validation and exact sums
# ---------------------------------------------------------------------------

def test_core_cost_none_and_empty_are_zero():
    assert _core_cost(None) == 0.0
    assert _core_cost([]) == 0.0


def test_core_cost_exact_sum():
    holdings = [
        {"product_id": "BTC-USD", "total_cost": 100.25},
        {"product_id": "ETH-USD", "total_cost": 200.75},
    ]
    assert _core_cost(holdings) == 301.0


def test_core_cost_rejects_malformed_holdings():
    with pytest.raises(PaperLedgerError, match="core_holdings must be an array"):
        _core_cost({})
    with pytest.raises(PaperLedgerError, match="core_holdings\\[0\\] must be an object"):
        _core_cost(["BTC-USD"])
    with pytest.raises(
        PaperLedgerError,
        match="core_holdings\\[0\\].product_id must be a non-empty string",
    ):
        _core_cost([{"product_id": "  ", "total_cost": 1.0}])
    with pytest.raises(
        PaperLedgerError,
        match="core_holdings\\[1\\].total_cost must not be negative",
    ):
        _core_cost([
            {"product_id": "BTC-USD", "total_cost": 1.0},
            {"product_id": "ETH-USD", "total_cost": -1.0},
        ])


# ---------------------------------------------------------------------------
# formula_components -- strict state validation
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "mutate, message",
    [
        (lambda s: s.update(paper_cash=True), "paper_cash must be a JSON number"),
        (lambda s: s.update(paper_starting_capital="10000"),
         "paper_starting_capital must be a JSON number"),
        (lambda s: s.update(paper_realized_pnl=math.inf),
         "paper_realized_pnl must be finite"),
        (lambda s: s.update(paper_positions={}), "paper_positions must be an array"),
        (lambda s: s.update(core_holdings={}), "core_holdings must be an array"),
    ],
)
def test_formula_components_rejects_bad_top_level_fields(mutate, message):
    state = _state()
    mutate(state)
    with pytest.raises(PaperLedgerError, match=message):
        formula_components(state)


def test_formula_components_rejects_non_object_root():
    for bad in (None, [], "state", 1):
        with pytest.raises(PaperLedgerError, match="state root must be an object"):
            formula_components(bad)


@pytest.mark.parametrize(
    "patch, message",
    [
        ({"product_id": ""}, "paper_positions\\[0\\].product_id must be a non-empty string"),
        ({"entry_notional": -1.0}, "paper_positions\\[0\\].entry_notional must not be negative"),
        ({"leverage": 0.0}, "paper_positions\\[0\\].leverage must be greater than zero"),
        ({"leverage": -2.0}, "paper_positions\\[0\\].leverage must be greater than zero"),
        ({"fees_paid": -0.01}, "paper_positions\\[0\\].fees_paid must not be negative"),
        ({"cum_funding": "1.5"}, "paper_positions\\[0\\].cum_funding must be a JSON number"),
    ],
)
def test_formula_components_rejects_bad_position_fields(patch, message):
    state = _state()
    state["paper_positions"][0].update(patch)
    with pytest.raises(PaperLedgerError, match=message):
        formula_components(state)


def test_formula_components_rejects_non_object_position():
    state = _state()
    state["paper_positions"] = [None]
    with pytest.raises(PaperLedgerError, match="paper_positions\\[0\\] must be an object"):
        formula_components(state)


# ---------------------------------------------------------------------------
# soft_difference -- fail-soft wrapper
# ---------------------------------------------------------------------------

def test_soft_difference_returns_exact_difference():
    assert soft_difference(_state()) == 1_852.0
    assert soft_difference(_state(cash=7_148.0)) == 0.0


def test_soft_difference_returns_none_for_malformed_state():
    assert soft_difference({"status": "pending"}) is None
    assert soft_difference([]) is None
    state = _state()
    state["paper_cash"] = "9000"
    assert soft_difference(state) is None


# ---------------------------------------------------------------------------
# describe / constants / error alias
# ---------------------------------------------------------------------------

def test_describe_exact_string():
    text = describe(formula_components(_state()))
    assert text == (
        "cash=9000.00 but expected=7148.00 "
        "(start=10000.00 +realized=125.00 +core_realized=30.00 "
        "-open_margin=2250.00 -open_fees=6.00 -open_funding=1.00 "
        "-core_cost=750.00)"
    )


def test_describe_negative_difference_exact_string():
    text = describe(formula_components(_state(cash=7_000.0)))
    assert "cash=7000.00 but expected=7148.00" in text
    assert "(start=10000.00 +realized=125.00 +core_realized=30.00 " in text


def test_tolerance_and_error_alias():
    assert TOLERANCE == 1.0
    assert ReconciliationError is PaperLedgerError
    assert issubclass(PaperLedgerError, ValueError)
    assert "formula_components" in paper_ledger.__all__
    assert "describe" in paper_ledger.__all__
