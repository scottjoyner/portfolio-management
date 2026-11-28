"""Feed staleness monitoring."""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Optional


@dataclass
class FeedStalenessMonitor:
    stale_threshold_s: float = 60.0
    _last_update: Optional[float] = None

    def mark_updated(self, ts: Optional[float] = None) -> None:
        self._last_update = ts if ts is not None else time.time()

    def age_s(self, now: Optional[float] = None) -> float:
        if self._last_update is None:
            return float("inf")
        now = now if now is not None else time.time()
        return max(0.0, now - self._last_update)

    def is_stale(self, now: Optional[float] = None) -> bool:
        return self.age_s(now) > self.stale_threshold_s
