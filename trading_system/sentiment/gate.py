"""Sentiment signal gating.

Gates promotion of sentiment-derived signals on rolling out-of-sample
performance. If the rolling hit rate falls below a threshold, sentiment
signals are suppressed (fail-closed).
"""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Deque, Optional


@dataclass
class SentimentGate:
    window: int = 50
    min_hit_rate: float = 0.52
    min_samples: int = 20
    _outcomes: Deque[bool] = field(default_factory=lambda: deque(maxlen=50))

    def record(self, correct: bool) -> None:
        self._outcomes.append(bool(correct))

    @property
    def samples(self) -> int:
        return len(self._outcomes)

    @property
    def hit_rate(self) -> float:
        if not self._outcomes:
            return 0.0
        return sum(1 for x in self._outcomes if x) / len(self._outcomes)

    def enabled(self) -> bool:
        if self.samples < self.min_samples:
            return False  # fail-closed until enough evidence
        return self.hit_rate >= self.min_hit_rate

    def allow_signal(self, score: float) -> bool:
        if not self.enabled():
            return False
        # additionally require non-trivial score
        return abs(score) > 0.0
