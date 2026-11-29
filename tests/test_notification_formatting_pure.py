"""Hermetic, exact-value tests for the pure notification-formatting helpers.

Targets ``notification.TradeNotifier``. This helper was not part of the earlier
quality_c / hermes_mtf / hermes_portfolio / ensemble / risk-math / risk-parity /
slippage / execution-state-machine bursts.

The three helpers under test (``_build_subject``, ``_build_html`` and
``_compute_risk_reward``) are pure: they read only their in-memory dict
arguments and the strings captured by the constructor. Instantiating a
``TradeNotifier`` opens no socket, reads no credential, clock or data file, and
the SMTP-sending path is never invoked here. Every assertion pins an exact
string or number rather than a broad inequality.

Every test is marked ``network_block`` so a forgotten I/O dependency fails
fast.
"""

from __future__ import annotations

import pytest

from notification import TradeNotifier


pytestmark = pytest.mark.network_block


def _notifier(approval_base_url: str = "http://host:8080") -> TradeNotifier:
    """Build a notifier from inert strings; no network or real credentials."""
    return TradeNotifier(
        smtp_host="smtp.invalid",
        smtp_port=465,
        smtp_user="user@example.invalid",
        smtp_password="not-a-real-password",
        from_addr="from@example.invalid",
        to_addr="to@example.invalid",
        approval_base_url=approval_base_url,
    )


# ---------------------------------------------------------------------------
# _compute_risk_reward -- exact numeric formulas
# ---------------------------------------------------------------------------

def test_risk_reward_ev_and_fee_exact():
    rr = _notifier()._compute_risk_reward(
        {"size_usd": 1000, "expected_fee": 10.0},
        {"win_rate": 0.6, "profit_factor": 2.0, "max_drawdown_pct": 5.0},
    )
    # fee_pct = 10 / 1000 * 100 = 1.0
    # ratio = pf*(1-wr)/wr = 2*0.4/0.6 = 4/3; ev = 0.6*(4/3) - 0.4 = 0.4
    # ev_dollars = 0.4 * 1000 = 400.0
    assert rr == {"ev": 400.0, "fee_pct": 1.0, "max_dd": 5.0}


def test_risk_reward_second_exact_case():
    rr = _notifier()._compute_risk_reward(
        {"size_usd": 500, "expected_fee": 2.5},
        {"win_rate": 0.5, "profit_factor": 3.0, "max_drawdown_pct": 7.25},
    )
    # fee_pct = 2.5 / 500 * 100 = 0.5
    # ratio = 3*(1-0.5)/0.5 = 3; ev = 0.5*3 - 0.5 = 1.0; ev_dollars = 500
    assert rr == {"ev": 500.0, "fee_pct": 0.5, "max_dd": 7.25}


def test_risk_reward_negative_ev_exact():
    rr = _notifier()._compute_risk_reward(
        {"size_usd": 1000, "expected_fee": 0.0},
        {"win_rate": 0.5, "profit_factor": 0.5, "max_drawdown_pct": 0},
    )
    # ratio = 0.5*0.5/0.5 = 0.5; ev = 0.5*0.5 - 0.5 = -0.25; *1000 = -250
    assert rr == {"ev": -250.0, "fee_pct": 0.0, "max_dd": 0}


def test_risk_reward_zero_size_yields_zero_fee_and_ev():
    rr = _notifier()._compute_risk_reward(
        {"size_usd": 0, "expected_fee": 5.0},
        {"win_rate": 0.6, "profit_factor": 2.0, "max_drawdown_pct": 5.0},
    )
    assert rr["fee_pct"] == 0.0  # guarded by size > 0
    assert rr["ev"] == 0.0  # ev * size, size is 0


def test_risk_reward_guards_force_zero_ev():
    n = _notifier()
    opp = {"size_usd": 1000, "expected_fee": 10.0}
    # win_rate == 0 -> the "win_rate > 0" branch is skipped
    assert n._compute_risk_reward(opp, {"win_rate": 0, "profit_factor": 2.0})["ev"] == 0
    # profit_factor == 1.0 -> the "profit_factor != 1.0" branch is skipped
    assert n._compute_risk_reward(opp, {"win_rate": 0.6, "profit_factor": 1.0})["ev"] == 0
    # profit_factor == 0 -> same guard
    assert n._compute_risk_reward(opp, {"win_rate": 0.6, "profit_factor": 0})["ev"] == 0


# ---------------------------------------------------------------------------
# _build_subject -- exact formatted strings
# ---------------------------------------------------------------------------

def test_build_subject_buy_exact():
    subject = _notifier()._build_subject(
        {"side": "BUY", "type": "momentum", "size_usd": 1234, "currency": "BTC-USD"}
    )
    assert subject == "[TRADE ALERT] 🟢 MOMENTUM BUY $1234 BTC-USD"


def test_build_subject_sell_exact():
    subject = _notifier()._build_subject(
        {"side": "SELL", "type": "rebalance", "size_usd": 5000, "currency": "ETH-USD"}
    )
    assert subject == "[TRADE ALERT] 🔴 REBALANCE SELL $5000 ETH-USD"


def test_build_subject_non_buy_side_is_red_and_type_uppercased():
    # A lowercase "buy" is not equal to "BUY", so the icon is red; the
    # strategy type is still uppercased.
    subject = _notifier()._build_subject(
        {"side": "buy", "type": "x", "size_usd": 10, "currency": "C"}
    )
    assert subject == "[TRADE ALERT] 🔴 X buy $10 C"


def test_build_subject_missing_fields_use_defaults():
    assert _notifier()._build_subject({}) == "[TRADE ALERT] 🔴   $0 "


# ---------------------------------------------------------------------------
# _build_html -- exact structural strings and numeric formatting
# ---------------------------------------------------------------------------

def _full_opp() -> dict:
    return {
        "side": "BUY",
        "type": "momentum",
        "size_usd": 1234.567,
        "currency": "BTC-USD",
        "reason": "breakout",
        "expected_fee": 2.5,
        "priority": 0.456,
    }


def _full_verdict() -> dict:
    return {
        "win_rate": 0.6,
        "sharpe_ratio": 1.25,
        "profit_factor": 1.5,
        "max_drawdown_pct": 5.26,
        "strategy": "ema_cross",
        "currency": "BTC-USD",
    }


def test_build_html_approval_urls_and_header_exact():
    # A trailing slash in the configured base must be stripped exactly once.
    n = _notifier("http://host:8080/")
    assert n.approval_base_url == "http://host:8080"
    html = n._build_html(_full_opp(), {}, None, token="tok123")
    assert 'href="http://host:8080/approve/tok123"' in html
    assert 'href="http://host:8080/deny/tok123"' in html
    assert "🟢 BUY" in html
    assert "🔴 SELL" not in html


def test_build_html_numeric_cells_exact():
    html = _notifier()._build_html(_full_opp(), {}, None, token="tok123")
    assert ">$1234.57</td>" in html  # size_usd formatted to 2 decimals
    assert ">$2.50</td>" in html  # expected_fee formatted to 2 decimals
    assert ">0.46</td>" in html  # priority formatted to 2 decimals
    assert ">MOMENTUM</td>" in html  # type uppercased
    assert "breakout" in html  # reason cell


def test_build_html_footer_token_truncation_and_state_exact():
    html = _notifier()._build_html(
        _full_opp(), {"total_value": 100000, "usdc_balance": 5000},
        None, token="abcdefghijklmnop",
    )
    assert "Token: abcdefghijkl… | Portfolio: $100000 | USDC: $5000" in html

    short = _notifier()._build_html(_full_opp(), {}, None, token="short")
    assert "Token: short… | Portfolio: $0 | USDC: $0" in short


def test_build_html_without_verdict_has_no_risk_reward_section():
    html = _notifier()._build_html(_full_opp(), {}, None, token="t")
    assert "Risk / Reward" not in html
    assert "Win Rate" not in html


def test_build_html_verdict_rows_exact():
    html = _notifier()._build_html(
        _full_opp(), {}, _full_verdict(), token="t"
    )
    assert "Risk / Reward" in html
    assert ">60%</td>" in html  # win_rate * 100, 0 decimals
    assert ">1.25</td>" in html  # sharpe_ratio
    assert ">1.50</td>" in html  # profit_factor
    assert ">5.3%</td>" in html  # max_drawdown_pct, 1 decimal
    assert ">0.20%</td>" in html  # fee_pct = 2.5 / 1234.567 * 100
    assert "(ema_cross on BTC-USD)" in html


def test_build_html_expected_value_color_and_sign_exact():
    n = _notifier()
    opp = {"size_usd": 1000, "expected_fee": 10.0}
    positive = n._build_html(
        opp, {},
        {"win_rate": 0.6, "profit_factor": 2.0, "max_drawdown_pct": 5,
         "sharpe_ratio": 1.2, "strategy": "s", "currency": "C"},
        token="t",
    )
    assert "font-weight:bold;color:#28a745;" in positive
    assert "+$400</td>" in positive

    negative = n._build_html(
        opp, {},
        {"win_rate": 0.5, "profit_factor": 0.5, "max_drawdown_pct": 5,
         "sharpe_ratio": 1.2, "strategy": "s", "currency": "C"},
        token="t",
    )
    assert "font-weight:bold;color:#dc3545;" in negative
    assert "-$250</td>" in negative


def test_build_html_sell_header_is_red():
    sell = dict(_full_opp(), side="SELL")
    html = _notifier()._build_html(sell, {}, None, token="t")
    assert "🔴 SELL" in html
    assert "🟢 BUY" not in html
