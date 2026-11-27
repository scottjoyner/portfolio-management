"""P/L attribution helpers for trading.

Provides realized and unrealized P/L aggregation from trade records and
current positions, suitable for dashboard/operator reporting.
"""

from __future__ import annotations

from collections import defaultdict
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional


@dataclass
class RealizedPnL:
    symbol: str
    strategy: str
    pnl_usd: float
    trades: int
    wins: int
    losses: int

    @property
    def win_rate(self) -> float:
        if self.trades == 0:
            return 0.0
        return self.wins / self.trades


@dataclass
class UnrealizedPnL:
    symbol: str
    quantity: float
    avg_cost: float
    current_price: float
    value: float
    cost_basis: float
    pnl_usd: float
    pnl_pct: float


def _trade_side(trade: Dict[str, Any]) -> str:
    side = str(trade.get("side") or trade.get("type") or trade.get("action") or "").upper()
    return side


def _trade_symbol(trade: Dict[str, Any]) -> str:
    return str(trade.get("symbol") or trade.get("currency") or trade.get("product_id") or "")


def realized_pnl_by_symbol(trades: List[Dict[str, Any]]) -> Dict[str, float]:
    """Sum pnl_usd per symbol from trade records."""
    out: Dict[str, float] = defaultdict(float)
    for t in trades:
        sym = _trade_symbol(t)
        out[sym] += float(t.get("pnl_usd", 0.0) or 0.0)
    return dict(out)


def realized_pnl_by_strategy(trades: List[Dict[str, Any]]) -> Dict[str, float]:
    out: Dict[str, float] = defaultdict(float)
    for t in trades:
        strat = str(t.get("strategy") or t.get("type") or "unknown")
        out[strat] += float(t.get("pnl_usd", 0.0) or 0.0)
    return dict(out)


def realized_summary(trades: List[Dict[str, Any]]) -> Dict[str, RealizedPnL]:
    """Aggregate realized P/L per (symbol, strategy)."""
    agg: Dict[tuple, RealizedPnL] = {}
    for t in trades:
        sym = _trade_symbol(t)
        strat = str(t.get("strategy") or t.get("type") or "unknown")
        key = (sym, strat)
        if key not in agg:
            agg[key] = RealizedPnL(symbol=sym, strategy=strat, pnl_usd=0.0, trades=0, wins=0, losses=0)
        r = agg[key]
        pnl = float(t.get("pnl_usd", 0.0) or 0.0)
        r.pnl_usd += pnl
        r.trades += 1
        if pnl > 0:
            r.wins += 1
        elif pnl < 0:
            r.losses += 1
    return {f"{k[0]}|{k[1]}": v for k, v in agg.items()}


def unrealized_pnl(positions: List[Dict[str, Any]]) -> List[UnrealizedPnL]:
    """Compute unrealized P/L for a list of positions.

    Each position dict should contain: symbol, quantity, avg_cost (or cost_basis),
    current_price (or price). Missing fields default to 0.
    """
    out: List[UnrealizedPnL] = []
    for p in positions:
        sym = str(p.get("symbol") or p.get("currency") or p.get("product_id") or "")
        qty = float(p.get("quantity") or p.get("total") or 0.0)
        avg_cost = float(p.get("avg_cost") or p.get("cost_basis_per_unit") or p.get("price") or 0.0)
        # If cost_basis provided as total, derive per-unit
        if "cost_basis" in p and qty and not p.get("avg_cost"):
            avg_cost = float(p["cost_basis"]) / qty
        current = float(p.get("current_price") or p.get("market_price") or p.get("price") or 0.0)
        cost_basis = avg_cost * qty
        value = current * qty
        pnl = value - cost_basis
        pct = (pnl / cost_basis * 100.0) if cost_basis else 0.0
        out.append(UnrealizedPnL(
            symbol=sym, quantity=qty, avg_cost=avg_cost, current_price=current,
            value=value, cost_basis=cost_basis, pnl_usd=pnl, pnl_pct=pct,
        ))
    return out


def total_pnl(trades: List[Dict[str, Any]], positions: List[Dict[str, Any]]) -> Dict[str, float]:
    """Aggregate realized + unrealized P/L."""
    realized = sum(float(t.get("pnl_usd", 0.0) or 0.0) for t in trades)
    unrealized = sum(u.pnl_usd for u in unrealized_pnl(positions))
    return {
        "realized_usd": realized,
        "unrealized_usd": unrealized,
        "total_usd": realized + unrealized,
    }


def daily_realized_series(trades: List[Dict[str, Any]]) -> Dict[str, float]:
    """Group realized P/L by day (YYYY-MM-DD) from trade timestamps."""
    out: Dict[str, float] = defaultdict(float)
    for t in trades:
        ts = t.get("timestamp") or t.get("ts")
        day = ""
        if isinstance(ts, (int, float)):
            try:
                day = datetime.utcfromtimestamp(ts).date().isoformat()
            except (ValueError, OSError):
                day = ""
        elif isinstance(ts, str) and ts:
            day = ts[:10]
        if not day:
            continue
        out[day] += float(t.get("pnl_usd", 0.0) or 0.0)
    return dict(sorted(out.items()))
