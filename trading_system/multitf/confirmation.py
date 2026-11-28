"""Multi-timeframe confirmation helper.

Combines short/medium/long timeframe trend scores into a single
confirmation multiplier used to scale signal conviction.
"""

from __future__ import annotations

from typing import Optional


def tf_confirmation(
    short_score: float,
    medium_score: Optional[float] = None,
    long_score: Optional[float] = None,
    weights: Optional[tuple] = None,
) -> float:
    """Return a multiplier in [0.5, 1.5] based on cross-timeframe agreement.

    All scores in [-1, 1]. When timeframes agree in sign, boost; when they
    disagree, penalize.
    """
    if weights is None:
        weights = (0.5, 0.3, 0.2)
    scores = [short_score]
    ws = [weights[0]]
    if medium_score is not None:
        scores.append(medium_score)
        ws.append(weights[1] if len(weights) > 1 else 0.3)
    if long_score is not None:
        scores.append(long_score)
        ws.append(weights[2] if len(weights) > 2 else 0.2)
    # normalize weights
    total_w = sum(ws)
    ws = [w / total_w for w in ws]
    composite = sum(s * w for s, w in zip(scores, ws))
    # agreement: fraction of scores with same sign as composite
    if composite == 0:
        return 1.0
    sign = 1 if composite > 0 else -1
    agree = sum(1 for s in scores if (1 if s > 0 else (-1 if s < 0 else 0)) == sign)
    agreement_ratio = agree / len(scores)
    # map agreement to multiplier
    mult = 0.5 + agreement_ratio  # 0.5..1.5
    # also scale by magnitude of composite
    mult *= 0.8 + 0.2 * min(1.0, abs(composite))
    return max(0.5, min(1.5, mult))
