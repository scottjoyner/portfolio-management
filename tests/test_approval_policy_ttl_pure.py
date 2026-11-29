"""Hermetic exact-value tests for the approval-policy TTL helpers in
``approval_server.py``.

``parse_timestamp``, ``is_expired`` and ``stamp_approval_timestamps`` are the
pure gate that decides whether a human approve click is still valid. They were
not covered by the earlier quality_c / hermes_mtf / hermes_portfolio / ensemble
/ risk / risk-parity / slippage / state-machine / notifications / paper-ledger
test bursts.

The module is loaded by file path with a stub ``trading_paths`` injected into
``sys.modules`` and its ``time`` name replaced by a fixed clock. No HTTP
server, file I/O, network or credential path is touched: every result below
depends only on the literal inputs.
"""

from __future__ import annotations

import importlib.util
import sys
import types
from pathlib import Path

import pytest

_MODULE_PATH = Path(__file__).resolve().parents[1] / "approval_server.py"

NOW = 1_700_000_000.0  # 2023-11-14T22:13:20Z
TTL = 24 * 60 * 60  # 86400 seconds


class _FixedClock:
    """Drop-in replacement for the module's ``time`` name."""

    def __init__(self, now):
        self.now = now

    def time(self):
        return self.now


@pytest.fixture(scope="module")
def approval_policy():
    """Load approval_server.py against stubs; never start its HTTP server."""
    stub = types.ModuleType("trading_paths")
    stub.resolve = lambda path: f"/stub/{path}"
    saved = sys.modules.get("trading_paths")
    sys.modules["trading_paths"] = stub
    spec = importlib.util.spec_from_file_location(
        "approval_policy_ttl_pure", _MODULE_PATH
    )
    mod = importlib.util.module_from_spec(spec)
    try:
        spec.loader.exec_module(mod)
        yield mod
    finally:
        if saved is None:
            sys.modules.pop("trading_paths", None)
        else:
            sys.modules["trading_paths"] = saved


@pytest.fixture(autouse=True)
def _fixed_clock(approval_policy):
    """Pin the clock and default TTL for every test in this module."""
    approval_policy.time = _FixedClock(NOW)
    assert approval_policy.DEFAULT_APPROVAL_TTL_SECONDS == TTL


# ---------------------------------------------------------------------------
# parse_timestamp
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "value, expected",
    [
        (1700000000, 1700000000.0),
        (1700000000.5, 1700000000.5),
        (0, 0.0),
        (-1, -1.0),
        ("1700000000", 1700000000.0),
        (" 1700000000.25 ", 1700000000.25),
        ("2023-11-14T22:13:20Z", 1700000000.0),
        ("2023-11-15T00:13:20+02:00", 1700000000.0),
        ("2023-11-14T22:13:20", 1700000000.0),
        ("2023-11-14T22:13:20.500000", 1700000000.5),
        ("2023-11-14", 1699920000.0),
    ],
)
def test_parse_timestamp_accepts_exact_values(approval_policy, value, expected):
    assert approval_policy.parse_timestamp(value) == expected


@pytest.mark.parametrize(
    "value",
    [
        True,
        False,
        None,
        "",
        "   ",
        "not-a-timestamp",
        "2023-13-45",
        [],
        {},
        object(),
    ],
)
def test_parse_timestamp_rejects_unusable_values(approval_policy, value):
    assert approval_policy.parse_timestamp(value) is None


def test_parse_timestamp_returns_float_not_string(approval_policy):
    result = approval_policy.parse_timestamp("1700000000")
    assert isinstance(result, float)
    assert type(result) is float


# ---------------------------------------------------------------------------
# is_expired -- explicit expiry_ts wins
# ---------------------------------------------------------------------------

@pytest.mark.parametrize("record", [None, [], "x", 42])
def test_is_expired_rejects_non_dict_record(approval_policy, record):
    assert approval_policy.is_expired(record) is True


@pytest.mark.parametrize(
    "expiry, expected",
    [
        (NOW - 1, True),
        (NOW, False),  # strict '<': equality is treated as still valid
        (NOW + 1, False),
        ("1700000000.5", False),
        (str(NOW - 1), True),
    ],
)
def test_is_expired_honors_explicit_expiry_ts(approval_policy, expiry, expected):
    record = {"expiry_ts": expiry, "created_at": NOW - 100 * TTL}
    assert approval_policy.is_expired(record) is expected


@pytest.mark.parametrize("bad", ["garbage", None, "", True, [], {}])
def test_is_expired_treats_unreadable_expiry_as_expired_even_with_fresh_created(
    approval_policy, bad
):
    # A corrupt explicit expiry must never fall back to a fresh created_at.
    record = {"expiry_ts": bad, "created_at": NOW}
    assert approval_policy.is_expired(record) is True


def test_is_expired_explicit_expiry_overrides_stale_created_at(approval_policy):
    assert approval_policy.is_expired(
        {"expiry_ts": NOW + 10, "created_at": NOW - 10 * TTL}
    ) is False
    assert approval_policy.is_expired(
        {"expiry_ts": NOW - 10, "created_at": NOW}
    ) is True


# ---------------------------------------------------------------------------
# is_expired -- created_at + ttl fallback
# ---------------------------------------------------------------------------

@pytest.mark.parametrize(
    "created, ttl, expected",
    [
        (NOW - TTL - 1, TTL, True),
        (NOW - TTL, TTL, False),  # exact boundary: (created + ttl) < now
        (NOW - TTL + 1, TTL, False),
        (NOW - 101, 100, True),
        (NOW - 100, 100, False),
        (NOW - 99, 100, False),
        (NOW, 0, False),
        (NOW - 1, 0, True),
        ("2023-11-14T22:13:20Z", TTL, False),
        ("1700000000", TTL, False),
    ],
)
def test_is_expired_created_at_plus_ttl(approval_policy, created, ttl, expected):
    assert approval_policy.is_expired({"created_at": created}, ttl) is expected


def test_is_expired_uses_default_ttl_when_omitted(approval_policy):
    assert approval_policy.is_expired({"created_at": NOW - TTL + 1}) is False
    assert approval_policy.is_expired({"created_at": NOW - TTL - 1}) is True


@pytest.mark.parametrize(
    "record",
    [
        {},
        {"created_at": None},
        {"created_at": "bogus"},
        {"created_at": True},
        {"created_at": []},
    ],
)
def test_is_expired_missing_or_unreadable_created_at_is_expired(
    approval_policy, record
):
    assert approval_policy.is_expired(record) is True


# ---------------------------------------------------------------------------
# stamp_approval_timestamps
# ---------------------------------------------------------------------------

def test_stamp_populates_created_at_and_expiry_ts_in_place(approval_policy):
    record = {}
    result = approval_policy.stamp_approval_timestamps(record)
    assert result is record
    assert result == {"created_at": NOW, "expiry_ts": NOW + TTL}


def test_stamp_is_idempotent_under_a_later_clock(approval_policy):
    record = {}
    approval_policy.stamp_approval_timestamps(record)
    approval_policy.time = _FixedClock(NOW + 10 * TTL)
    result = approval_policy.stamp_approval_timestamps(record)
    assert result == {"created_at": NOW, "expiry_ts": NOW + TTL}


@pytest.mark.parametrize(
    "created, expected_expiry",
    [
        (NOW - 100, NOW - 100 + TTL),
        ("1700000000", NOW + TTL),
        ("2023-11-14T22:13:20Z", NOW + TTL),
        (0, 0 + TTL),
        ("2023-11-14T22:13:20.500000", NOW + 0.5 + TTL),
    ],
)
def test_stamp_derives_expiry_from_existing_created_at(
    approval_policy, created, expected_expiry
):
    record = {"created_at": created}
    approval_policy.stamp_approval_timestamps(record)
    assert record["created_at"] == created
    assert record["expiry_ts"] == expected_expiry


def test_stamp_preserves_explicit_expiry_ts(approval_policy):
    record = {"created_at": NOW, "expiry_ts": NOW + 5}
    result = approval_policy.stamp_approval_timestamps(record)
    assert result["expiry_ts"] == NOW + 5


def test_stamp_with_custom_ttl(approval_policy):
    record = {}
    approval_policy.stamp_approval_timestamps(record, ttl_seconds=60)
    assert record == {"created_at": NOW, "expiry_ts": NOW + 60}


@pytest.mark.parametrize("bad", ["bogus", True, [], {}, "   "])
def test_stamp_does_not_grant_fresh_ttl_for_unreadable_created_at(
    approval_policy, bad
):
    record = {"created_at": bad}
    approval_policy.stamp_approval_timestamps(record)
    assert record["expiry_ts"] is None
    assert approval_policy.is_expired(record) is True


def test_stamp_none_expiry_is_derived_from_valid_created_at(approval_policy):
    record = {"created_at": NOW, "expiry_ts": None}
    approval_policy.stamp_approval_timestamps(record)
    assert record["expiry_ts"] == NOW + TTL
