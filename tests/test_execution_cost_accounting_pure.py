"""Hermetic, exact-value tests for the execution cost accounting helpers.

Targets ``scripts/hermes_agent_accounting.py``: the versioned, symmetric paper
accounting module that charges entry/exit fees on traded notional and
reconciles realized P&L to cash. It imports only ``copy``, ``datetime``,
``math`` and ``typing``; all arithmetic is performed on in-memory dicts.

The clock is pinned with ``monkeypatch`` and every test is marked
``network_block``, so no socket, credential, data file or operator state is
touched. Every assertion pins an exact number, string, dict or error message.
"""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
_SPEC = importlib.util.spec_from_file_location(
    "hermes_agent_accounting_pure", ROOT / "scripts" / "hermes_agent_accounting.py"
)
assert _SPEC is not None and _SPEC.loader is not None
acct = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(acct)

FIXED_TS = "2026-01-02T03:04:05+00:00"


@pytest.fixture(autouse=True)
def _fixed_clock(monkeypatch):
    monkeypatch.setattr(acct, "utc_now", lambda: FIXED_TS)


pytestmark = pytest.mark.network_block


def _ledger(capital: float = 1_000.0) -> dict:
    return acct.new_ledger(capital)


def _long(ledger: dict, **overrides) -> dict:
    params = dict(
        product_id="BTC-USD",
        side="LONG",
        margin_usd=8.0,
        entry_price=8.0,
        leverage=2.0,
        fee_rate=0.125,
        timestamp=FIXED_TS,
    )
    params.update(overrides)
    return acct.open_position(ledger, **params)


# --------------------------------------------------------------------------
# construction and pure validators
# --------------------------------------------------------------------------


def test_new_ledger_exact_initial_state():
    assert _ledger() == {
        "schema_version": 2,
        "accounting_version": 2,
        "history_valid_from": FIXED_TS,
        "created_at": FIXED_TS,
        "starting_capital": 1_000.0,
        "cash": 1_000.0,
        "realized_pnl": 0.0,
        "fees_paid": 0.0,
        "positions": {},
        "trades": [],
        "equity": 1_000.0,
        "peak_equity": 1_000.0,
        "equity_curve": [1_000.0],
        "return_pct": 0.0,
        "ranking_eligible": True,
    }


def test_number_validators_exact_values_and_messages():
    assert acct._number("8", "x") == 8.0
    assert acct._positive(8, "x") == 8.0
    assert acct._non_negative(0, "x") == 0.0
    with pytest.raises(ValueError, match="^x must be finite$"):
        acct._number("inf", "x")
    with pytest.raises(ValueError, match="^x must be finite$"):
        acct._number(float("nan"), "x")
    with pytest.raises(ValueError, match="^x must be > 0$"):
        acct._positive(0, "x")
    with pytest.raises(ValueError, match="^x must be >= 0$"):
        acct._non_negative(-1, "x")
    with pytest.raises(ValueError, match="^starting_capital must be > 0$"):
        acct.new_ledger(0)


def test_side_key_and_trade_label_helpers_exact_strings():
    assert acct._side("long") == "LONG"
    assert acct._side("Short") == "SHORT"
    with pytest.raises(ValueError, match="^side must be LONG or SHORT$"):
        acct._side("flat")
    assert acct.position_key("btc-usd", "long") == "BTC-USD"
    assert acct.position_key("btc-usd", "SHORT") == "SHORT:BTC-USD"
    assert acct._trade_side("LONG", True, False) == "BUY_OPEN"
    assert acct._trade_side("LONG", True, True) == "BUY_ADD"
    assert acct._trade_side("LONG", False) == "BUY_CLOSE"
    assert acct._trade_side("SHORT", True, False) == "SHORT_OPEN"
    assert acct._trade_side("SHORT", True, True) == "SHORT_ADD"
    assert acct._trade_side("SHORT", False) == "SHORT_CLOSE"


def test_require_v2_exact_error_messages():
    acct.require_v2(_ledger())
    with pytest.raises(ValueError, match="^legacy_agent_ledger_requires_archive_and_reset$"):
        acct.require_v2({"accounting_version": 1, "ranking_eligible": True})
    with pytest.raises(ValueError, match="^agent_ledger_not_ranking_eligible$"):
        acct.require_v2({"accounting_version": 2, "ranking_eligible": False})


# --------------------------------------------------------------------------
# execution cost accounting
# --------------------------------------------------------------------------


def test_open_position_exact_entry_fee_cash_and_trade_fields():
    result = _long(_ledger())
    assert result["cash"] == 990.0  # 1000 - 8 margin - 2 fee
    assert result["fees_paid"] == 2.0
    assert result["realized_pnl"] == 0.0
    pos = result["positions"]["BTC-USD"]
    assert pos == {
        "product_id": "BTC-USD",
        "side": "LONG",
        "quantity": 2.0,  # 16 notional / 8 price
        "margin_usd": 8.0,
        "notional_usd": 16.0,
        "entry_price": 8.0,
        "leverage": 2.0,
        "entry_fees_usd": 2.0,
        "entries": 1,
        "adds": 0,
        "entry_ts": FIXED_TS,
        "accounting_version": 2,
        "regime": "",
        "setup": "",
        "base": 2.0,
        "cost_basis": 8.0,
        "exposure": 16.0,
    }
    assert result["trades"] == [
        {
            "ts": FIXED_TS,
            "product_id": "BTC-USD",
            "side": "BUY_OPEN",
            "direction": "LONG",
            "quote_size": 8.0,
            "margin_usd": 8.0,
            "exposure": 16.0,
            "notional_usd": 16.0,
            "base_size": 2.0,
            "quantity": 2.0,
            "fill_price": 8.0,
            "leverage": 2.0,
            "commission": 2.0,
            "entry_fee_usd": 2.0,
            "accounting_version": 2,
            "note": "",
            "regime": "",
            "setup": "",
            "live": False,
        }
    ]
    assert result["trades"][0]["entry_fee_usd"] == result["fees_paid"]


def test_add_position_exact_weighted_entry_price_and_fee():
    opened = _long(_ledger())
    added = _long(opened, margin_usd=10.0, entry_price=20.0)
    pos = added["positions"]["BTC-USD"]
    assert pos["quantity"] == 3.0  # 2 + 20/20
    assert pos["margin_usd"] == 18.0
    assert pos["notional_usd"] == 36.0
    assert pos["entry_price"] == 12.0  # (8*2 + 20*1) / 3
    assert pos["entry_fees_usd"] == 4.5  # 2.0 + 10*2*0.125
    assert pos["entries"] == 2
    assert pos["adds"] == 1
    assert added["cash"] == 977.5
    assert added["fees_paid"] == 4.5
    assert added["trades"][-1]["side"] == "BUY_ADD"
    assert added["trades"][-1]["commission"] == 2.5


def test_close_flat_long_exact_fee_reconciliation():
    opened = _long(_ledger())
    closed = acct.close_position(
        opened,
        product_id="BTC-USD",
        side="LONG",
        exit_price=8.0,
        fee_rate=0.125,
        timestamp=FIXED_TS,
    )
    assert closed["positions"] == {}
    assert closed["realized_pnl"] == -4.0  # -2 entry fee -2 exit fee
    assert closed["fees_paid"] == 4.0
    assert closed["cash"] == 996.0
    assert closed["cash"] - closed["starting_capital"] == closed["realized_pnl"]
    trade = closed["trades"][-1]
    assert trade["side"] == "BUY_CLOSE"
    assert trade["fraction"] == 1.0
    assert trade["margin_returned_usd"] == 8.0
    assert trade["notional_usd"] == 16.0
    assert trade["commission"] == 2.0
    assert trade["entry_fee_allocated_usd"] == 2.0
    assert trade["fees_total_usd"] == 4.0
    assert trade["gross_pnl"] == 0.0
    assert trade["realized_pnl"] == -4.0
    assert trade["live"] is False


def test_close_short_exact_gross_pnl_and_exit_fee():
    opened = _long(_ledger(), side="SHORT")
    closed = acct.close_position(
        opened,
        product_id="BTC-USD",
        side="SHORT",
        exit_price=4.0,
        fee_rate=0.125,
        timestamp=FIXED_TS,
    )
    assert opened["positions"]["SHORT:BTC-USD"]["quantity"] == 2.0
    assert closed["realized_pnl"] == 5.0  # 8 gross - 2 entry - 1 exit
    assert closed["fees_paid"] == 3.0
    assert closed["cash"] == 1_005.0
    assert closed["trades"][-1]["side"] == "SHORT_CLOSE"
    assert closed["trades"][-1]["gross_pnl"] == 8.0
    assert closed["trades"][-1]["commission"] == 1.0


def test_partial_close_exact_fee_allocation_over_two_round_trips():
    opened = _long(_ledger())
    half = acct.close_position(
        opened,
        product_id="BTC-USD",
        side="LONG",
        exit_price=16.0,
        fraction=0.5,
        fee_rate=0.125,
        timestamp=FIXED_TS,
    )
    pos = half["positions"]["BTC-USD"]
    assert (pos["quantity"], pos["margin_usd"], pos["notional_usd"]) == (1.0, 4.0, 8.0)
    assert (pos["entry_fees_usd"], pos["base"], pos["cost_basis"], pos["exposure"]) == (
        1.0, 1.0, 4.0, 8.0
    )
    assert half["realized_pnl"] == 5.0  # 8 gross - 1 entry - 2 exit
    assert half["cash"] == 1_000.0
    assert half["fees_paid"] == 4.0
    assert half["trades"][-1]["entry_fee_allocated_usd"] == 1.0
    rest = acct.close_position(
        half,
        product_id="BTC-USD",
        side="LONG",
        exit_price=16.0,
        fee_rate=0.125,
        timestamp=FIXED_TS,
    )
    assert rest["positions"] == {}
    assert rest["realized_pnl"] == 10.0
    assert rest["fees_paid"] == 6.0
    assert rest["cash"] == 1_010.0
    assert rest["cash"] - rest["starting_capital"] == rest["realized_pnl"]


def test_position_open_and_close_rejections_exact_messages():
    ledger = _long(_ledger())
    poor = _ledger()
    poor["cash"] = 9.0  # margin 8 + fee 2 is required
    with pytest.raises(ValueError, match="^insufficient_cash_for_margin_and_fee$"):
        _long(poor)
    with pytest.raises(ValueError, match="^cannot_mix_leverage_within_position$"):
        _long(ledger, leverage=3.0)
    tampered = _long(_ledger())
    tampered["positions"]["BTC-USD"]["side"] = "SHORT"
    with pytest.raises(ValueError, match="^position_side_mismatch$"):
        _long(tampered)
    with pytest.raises(ValueError, match="^fraction must be <= 1$"):
        acct.close_position(
            ledger, product_id="BTC-USD", side="LONG", exit_price=8.0, fraction=2.0
        )
    with pytest.raises(ValueError, match="^position_not_found$"):
        acct.close_position(ledger, product_id="ETH-USD", side="LONG", exit_price=8.0)


# --------------------------------------------------------------------------
# marking and invariants
# --------------------------------------------------------------------------


def _two_positions() -> dict:
    ledger = _long(_ledger())
    return _long(
        ledger,
        product_id="ETH-USD",
        side="SHORT",
        margin_usd=8.0,
        entry_price=16.0,
    )


def test_mark_to_market_exact_unrealized_reserved_and_missing():
    ledger = _two_positions()
    assert ledger["cash"] == 980.0
    snapshot = acct.mark_to_market(ledger, {"BTC-USD": 10.0, "ETH-USD": 12.0})
    assert snapshot["total_unrealized_pnl"] == 8.0  # (10-8)*2 + (16-12)*1
    assert snapshot["reserved_margin_usd"] == 16.0
    assert snapshot["equity"] == 1_004.0  # 980 + 16 + 8
    assert snapshot["missing_marks"] == []
    assert snapshot["positions"]["BTC-USD"]["unrealized_pnl"] == 4.0
    assert snapshot["positions"]["BTC-USD"]["mark_price"] == 10.0
    assert snapshot["positions"]["SHORT:ETH-USD"]["unrealized_pnl"] == 4.0

    missing = acct.mark_to_market(ledger, {"BTC-USD": 0.0, "ETH-USD": -1.0})
    assert missing["missing_marks"] == ["BTC-USD", "ETH-USD"]
    assert missing["equity"] is None
    assert missing["total_unrealized_pnl"] == 0.0
    assert missing["reserved_margin_usd"] == 16.0


def test_apply_marks_exact_curve_peak_and_return():
    ledger = _two_positions()
    up = acct.apply_marks(ledger, {"BTC-USD": 10.0, "ETH-USD": 12.0})
    assert up["equity"] == 1_004.0
    assert up["peak_equity"] == 1_004.0
    assert up["equity_curve"] == [1_000.0, 1_004.0]
    assert up["return_pct"] == 0.4
    assert up["last_marked_at"] == FIXED_TS

    down = acct.apply_marks(up, {"BTC-USD": 8.0, "ETH-USD": 16.0})
    assert down["equity"] == 996.0
    assert down["peak_equity"] == 1_004.0
    assert down["equity_curve"] == [1_000.0, 1_004.0, 996.0]
    assert down["return_pct"] == -0.4
    with pytest.raises(ValueError, match="^missing_position_marks$"):
        acct.apply_marks(ledger, {})


def test_assert_invariants_exact_error_messages():
    base = _ledger()
    acct.assert_invariants(base)

    negative_cash = _long(_ledger())
    negative_cash["cash"] = -1.0
    with pytest.raises(AssertionError, match="^cash_below_zero$"):
        acct.assert_invariants(negative_cash)

    def broken(key: str, value) -> dict:
        ledger = _long(_ledger())
        ledger["positions"]["BTC-USD"][key] = value
        return ledger

    cases = [
        ("accounting_version", 1, "position_accounting_version_invalid:BTC-USD"),
        ("notional_usd", 20.0, "notional_margin_leverage_mismatch:BTC-USD"),
        ("quantity", 3.0, "quantity_notional_price_mismatch:BTC-USD"),
        ("base", 3.0, "base_quantity_alias_mismatch:BTC-USD"),
        ("cost_basis", 9.0, "cost_basis_margin_alias_mismatch:BTC-USD"),
        ("exposure", 20.0, "exposure_notional_alias_mismatch:BTC-USD"),
    ]
    for key, value, message in cases:
        with pytest.raises(AssertionError, match=f"^{message}$"):
            acct.assert_invariants(broken(key, value))
