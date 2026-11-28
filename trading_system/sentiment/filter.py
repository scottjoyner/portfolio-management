"""Sentiment signal filtering using SentimentGate."""

from __future__ import annotations

from typing import Any, Dict, List

from trading_system.sentiment.gate import SentimentGate


def filter_sentiment_signals(
    gate: SentimentGate,
    signals: List[Dict[str, Any]],
    score_key: str = "score",
) -> List[Dict[str, Any]]:
    """Return only signals allowed by the gate.

    Each signal dict may contain a score; gate must be enabled and score
    non-trivial. Suppressed signals are dropped (fail-closed).
    """
    if not gate.enabled():
        return []
    out = []
    for s in signals:
        score = float(s.get(score_key, 0.0) or 0.0)
        if gate.allow_signal(score):
            out.append(s)
    return out
