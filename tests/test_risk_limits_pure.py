"""Hermetic exact-value tests for the pure risk-limit helpers in
``trading_system/risk/limits/service.py`` (the ``risk/limits`` submodule).

The earlier risk test burst covered ``trading_system.risk.engine`` and
``trading_system.risk.drawdown`` (concentration, VaR, drawdown) but never
touched this submodule. ``PositionLimit.allows_side`` and
``LimitManager.check_order`` are deterministic functions of their inputs:

* no module-level state, no clock, no filesystem, no network, no credentials;
* only ``dataclasses`` and ``decimal`` are imported.

Every assertion below pins an exact return value (including the exact reason
string), so the tests double as executable documentation of the fail-closed
behaviour of the order gate.
"""

from __future__ import annotations

from decimal import Decimal

import pytest

from trading_system.risk.limits.service import LimitManager, PositionLimit


def _limit(
    product_id: str = "BTC-USD",
    max_size: Decimal = Decimal("10"),
    max_notional: Decimal = Decimal("1000"),
    max_side: str = "both",
) -> PositionLimit:
    return PositionLimit(product_id, max_size, max_notional, max_side)


def _manager(*limits: PositionLimit, positions: dict[str, Decimal] | None = None) -> LimitManager:
    manager = LimitManager()
    for limit in limits:
        manager.set_limit(limit)
    if positions:
        for product_id, size in positions.items():
            manager.update_position(product_id, size)
    return manager


# ---------------------------------------------------------------------------
# PositionLimit.allows_side -- exact side gating
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("side", ["buy", "sell", "BUY", "SELL", "hold", ""])
def test_both_allows_every_side(side):
    assert _limit(max_side="both").allows_side(side) is True


@pytest.mark.parametrize("side", ["buy", "BUY", "Buy", "bUy"])
def test_buy_only_allows_buy_case_insensitively(side):
    assert _limit(max_side="buy").allows_side(side) is True


@pytest.mark.parametrize("side", ["sell", "SELL", "Sell", "buy", "BUY"])
def test_buy_only_rejects_sell(side):
    expected = side.lower() == "buy"
    assert _limit(max_side="buy").allows_side(side) is expected


@pytest.mark.parametrize("side", ["sell", "SELL", "Sell", "SEll"])
def test_sell_only_allows_sell_case_insensitively(side):
    assert _limit(max_side="sell").allows_side(side) is True


def test_sell_only_rejects_buy():
    assert _limit(max_side="sell").allows_side("buy") is False


def test_both_match_is_case_sensitive_at_the_field_level():
    # "both" is special-cased by exact string equality; a differently-cased
    # value is compared to the requested side instead of being treated as a
    # wildcard. This pins that exact behaviour.
    assert _limit(max_side="Both").allows_side("buy") is False
    assert _limit(max_side="Both").allows_side("both") is True


# ---------------------------------------------------------------------------
# check_order -- fail-closed gating and exact reason strings
# ---------------------------------------------------------------------------

def test_missing_limit_fails_closed_with_exact_reason():
    ok, reason = LimitManager().check_order("ETH-USD", "buy", Decimal("1"), Decimal("100"))
    assert ok is False
    assert reason == "no limit configured for ETH-USD; refusing rather than trading uncapped"


def test_remove_limit_restores_fail_closed_behaviour():
    manager = _manager(_limit())
    assert manager.check_order("BTC-USD", "buy", Decimal("1"), Decimal("100")) == (True, "")
    manager.remove_limit("BTC-USD")
    assert manager.check_order("BTC-USD", "buy", Decimal("1"), Decimal("100")) == (
        False,
        "no limit configured for BTC-USD; refusing rather than trading uncapped",
    )
    assert manager.limits == {}


def test_remove_unknown_limit_is_a_no_op():
    manager = _manager(_limit())
    manager.remove_limit("UNKNOWN")
    assert list(manager.limits) == ["BTC-USD"]


def test_set_limit_overwrites_previous_limit_for_the_same_product():
    manager = _manager(_limit(max_notional=Decimal("100")))
    assert manager.check_order("BTC-USD", "buy", Decimal("2"), Decimal("60"))[0] is False
    manager.set_limit(_limit(max_notional=Decimal("200")))
    assert manager.check_order("BTC-USD", "buy", Decimal("2"), Decimal("60")) == (True, "")


def test_disallowed_side_reason_is_exact():
    manager = _manager(_limit(max_side="buy"))
    assert manager.check_order("BTC-USD", "sell", Decimal("1"), Decimal("10")) == (
        False,
        "side sell not allowed for BTC-USD",
    )


def test_side_gating_precedes_size_validation():
    # Passing a zero size to a buy-only limit with a sell side must report the
    # side violation, proving the checks run in a fixed order.
    manager = _manager(_limit(max_side="buy"))
    assert manager.check_order("BTC-USD", "sell", Decimal("0"), Decimal("10")) == (
        False,
        "side sell not allowed for BTC-USD",
    )


# ---------------------------------------------------------------------------
# check_order -- non-positive / non-numeric inputs
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "size", [Decimal("0"), Decimal("-1"), 0, -1]
)
def test_nonpositive_size_is_rejected_with_exact_reason(size):
    manager = _manager(_limit())
    ok, reason = manager.check_order("BTC-USD", "buy", size, Decimal("100"))
    assert ok is False
    assert reason == f"order size {size} must be positive"


@pytest.mark.parametrize(
    "price", [Decimal("0"), Decimal("-5"), 0, -5]
)
def test_nonpositive_price_is_rejected_with_exact_reason(price):
    manager = _manager(_limit())
    ok, reason = manager.check_order("BTC-USD", "buy", Decimal("1"), price)
    assert ok is False
    assert reason == f"order price {price} must be positive"


@pytest.mark.parametrize(
    "size, price",
    [
        ("1", Decimal("100")),
        (Decimal("1"), "100"),
        (None, Decimal("100")),
        (Decimal("1"), None),
    ],
)
def test_non_numeric_size_or_price_uses_the_type_error_path(size, price):
    manager = _manager(_limit())
    assert manager.check_order("BTC-USD", "buy", size, price) == (
        False,
        "order size and price must be numeric",
    )


# ---------------------------------------------------------------------------
# check_order -- notional cap (exclusive upper bound)
# ---------------------------------------------------------------------------

def test_notional_exactly_at_cap_is_allowed():
    manager = _manager(_limit(max_notional=Decimal("1000")))
    assert manager.check_order("BTC-USD", "buy", Decimal("2"), Decimal("500")) == (True, "")


def test_notional_one_above_cap_is_rejected_with_exact_reason():
    manager = _manager(_limit(max_notional=Decimal("1000")))
    assert manager.check_order("BTC-USD", "buy", Decimal("2"), Decimal("501")) == (
        False,
        "order notional 1002 exceeds limit 1000",
    )


def test_notional_check_precedes_position_size_check():
    # Both caps would be breached: current 9 + 2 -> 11 > 10 and notional
    # 2 * 600 = 1200 > 1000. The notional reason must win.
    manager = _manager(_limit(), positions={"BTC-USD": Decimal("9")})
    assert manager.check_order("BTC-USD", "buy", Decimal("2"), Decimal("600")) == (
        False,
        "order notional 1200 exceeds limit 1000",
    )


# ---------------------------------------------------------------------------
# check_order -- position size cap, signed positions, side casing
# ---------------------------------------------------------------------------

def test_position_exactly_at_cap_is_allowed():
    manager = _manager(_limit())
    assert manager.check_order("BTC-USD", "buy", Decimal("10"), Decimal("1")) == (True, "")


def test_buy_that_would_exceed_position_cap_reports_exact_reason():
    manager = _manager(_limit(), positions={"BTC-USD": Decimal("9")})
    assert manager.check_order("BTC-USD", "buy", Decimal("2"), Decimal("1")) == (
        False,
        "position size 11 would exceed limit 10",
    )


def test_sell_from_flat_opens_a_short_and_is_size_capped_by_absolute_value():
    manager = _manager(_limit())
    assert manager.check_order("BTC-USD", "sell", Decimal("5"), Decimal("1")) == (True, "")
    assert manager.check_order("BTC-USD", "sell", Decimal("11"), Decimal("1")) == (
        False,
        "position size -11 would exceed limit 10",
    )


def test_update_position_allows_a_short_to_be_reduced_by_buying():
    manager = _manager(_limit(), positions={"BTC-USD": Decimal("-4")})
    assert manager.check_order("BTC-USD", "buy", Decimal("3"), Decimal("1")) == (True, "")
    assert manager.check_order("BTC-USD", "buy", Decimal("15"), Decimal("1")) == (
        False,
        "position size 11 would exceed limit 10",
    )


def test_capitalised_buy_passes_side_gate_but_subtracts_from_position():
    # allows_side() is case-insensitive, but the position arithmetic matches
    # the literal lowercase "buy". An uppercase "BUY" therefore reduces the
    # position instead of increasing it. Pin this exact asymmetry.
    manager = _manager(_limit(max_side="buy"), positions={"BTC-USD": Decimal("9")})
    assert manager.check_order("BTC-USD", "buy", Decimal("2"), Decimal("1")) == (
        False,
        "position size 11 would exceed limit 10",
    )
    assert manager.check_order("BTC-USD", "BUY", Decimal("2"), Decimal("1")) == (True, "")


def test_positions_are_isolated_per_product():
    manager = _manager(
        _limit("BTC-USD"),
        _limit("ETH-USD", max_size=Decimal("2"), max_notional=Decimal("200")),
        positions={"BTC-USD": Decimal("9")},
    )
    assert manager.check_order("ETH-USD", "buy", Decimal("2"), Decimal("10")) == (True, "")
    assert manager.check_order("BTC-USD", "buy", Decimal("1"), Decimal("1")) == (True, "")
    assert manager.check_order("ETH-USD", "buy", Decimal("3"), Decimal("10")) == (
        False,
        "position size 3 would exceed limit 2",
    )
