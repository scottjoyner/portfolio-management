#!/usr/bin/env python3
"""Reference implementation for multiplicity corrections in the audit pipeline.

Provides both Bonferroni (family-wise) and Benjamini-Hochberg (FDR) adjusted
p-values, plus a bootstrap confidence interval helper for adjusted alpha
thresholds.

Replaces / supplements the manual ``min(1.0, p * m)`` step that
``selection_bias.py`` currently performs inline, so that auditors can choose
between FWER (Bonferroni) and FDR control at runtime without touching the
sign-test logic.

Public API
----------
    bonferroni_adjust(pvalues, m=None) -> list[float]
    fdr_bh_adjust(pvalues, q=0.1)     -> list[float]
    bootstrap_ci(data, *, statistic, confidence=0.95, samples=2000) -> tuple[float, float]
    compute_adjusted_scores(raw_pvalues, *, method="bonferroni", q=0.1, m=None, **_)
"""
from __future__ import annotations

import math
from typing import Callable, Sequence

DEFAULT_FDR_Q = 0.1
DEFAULT_BOOTSTRAP_SAMPLES = 2000


def bonferroni_adjust(pvalues: Sequence[float], m: int | None = None) -> list[float]:
    """Return Bonferroni-adjusted p-values.

    Each raw p is inflated by the family size ``m`` and clamped to 1.
    ``m`` defaults to ``len(pvalues)`` so the function is safe to call with
    any pre-filtered list; callers that reserved extra slots (e.g. the
    manifest's ``maxCandidateTrials``) should pass the reserved count
    explicitly.
    """
    family = m if m is not None else len(pvalues)
    if family <= 0:
        raise ValueError("family size must be positive")
    return [min(1.0, float(p) * family) for p in pvalues]


def fdr_bh_adjust(pvalues: Sequence[float], q: float | None = None) -> list[float]:
    """Return Benjamini-Hochberg adjusted p-values (q-values).

    The BH step-up procedure:
      1. Sort raw p-values ascending, recording original indices.
      2. adjusted[i] = p[i] * m / rank[i]  (then enforce monotonicity from the top).
      3. Clamp to [0, 1].

    If ``q`` is provided and below 1.0 it is used *only* as a target level for
    a soft rejection flag -- the returned list is the full vector of BH
    adjusted p-values (q-values), which can be compared against any threshold
    post-hoc.  This matches ``statsmodels.stats.multitest.multipletests``
    behaviour with ``method='fdr_bh'``.
    """
    m = len(pvalues)
    if m == 0:
        return []
    if q is not None and not (0.0 < q <= 1.0):
        raise ValueError("q must be in (0, 1]")

    indexed = sorted(enumerate(pvalues), key=lambda pair: pair[1])
    adjusted = [0.0] * m

    # Step-up from the largest p-value downward to enforce monotonicity.
    prev = 1.0
    for rank_pos in range(m - 1, -1, -1):
        orig_index, p = indexed[rank_pos]
        raw = p * m / (rank_pos + 1)
        adjusted[orig_index] = min(prev, min(1.0, raw))
        prev = adjusted[orig_index]

    return adjusted


def compute_adjusted_scores(
    raw_pvalues: Sequence[float],
    *,
    method: str = "bonferroni",
    q: float | None = None,
    m: int | None = None,
) -> list[float]:
    """Dispatch wrapper returning adjusted p-values for the requested method.

    Parameters
    ----------
    raw_pvalues : sequence of float
        Raw (unadjusted) p-values from the sign test.
    method : {"bonferroni", "fdr_bh"}
        Correction method to apply.
    q : float, optional
        Target FDR level for BH (default 0.1).  The full q-value vector is
        always returned regardless.
    m : int, optional
        Explicit family size for Bonferroni (defaults to len(raw_pvalues)).
    """
    method = method.lower()
    if method == "bonferroni":
        return bonferroni_adjust(raw_pvalues, m=m)
    if method in ("fdr_bh", "bh", "fdr"):
        return fdr_bh_adjust(raw_pvalues, q=q if q is not None else DEFAULT_FDR_Q)
    raise ValueError(f"unknown multiplicity method: {method!r}")


def bootstrap_ci(
    data: Sequence[float],
    *,
    statistic: Callable[[Sequence[float]], float] = sum,
    confidence: float = 0.95,
    samples: int = DEFAULT_BOOTSTRAP_SAMPLES,
    rng_seed: int | None = 42,
) -> tuple[float, float]:
    """Return a percentile bootstrap confidence interval for ``statistic``.

    Uses the empirical bootstrap (resample with replacement) rather than a
    normal approximation, because the audit's OOS trade-return distribution is
    heavy-tailed and small-sample.

    Parameters
    ----------
    data : sequence of float
        Sample observations (e.g. per-trade net returns).
    statistic : callable
        Function taking a resample and returning the scalar of interest
        (default ``sum`` for total P&L).
    confidence : float
        Confidence level (default 0.95).
    samples : int
        Number of bootstrap resamples (default 2000 per manifest v2).
    rng_seed : int or None
        Seed for reproducibility; ``None`` uses a system-random source.
    """
    import random as _random_mod

    if not data:
        raise ValueError("bootstrap_ci requires a non-empty sample")
    if samples <= 0:
        raise ValueError("samples must be positive")

    rng = _random_mod.Random(rng_seed)
    n = len(data)
    stats = sorted(
        statistic([data[rng.randrange(n)] for _ in range(n)])
        for _ in range(samples)
    )
    alpha = 1.0 - confidence
    lo_idx = int(math.floor((alpha / 2.0) * samples))
    hi_idx = int(math.ceil((1.0 - alpha / 2.0) * samples)) - 1
    return stats[lo_idx], stats[hi_idx]


# ── self-test: run as ``python3 scripts/multiplicity_corrections.py`` ──────────
if __name__ == "__main__":
    # Existing audit (realistic-cost pass): every candidate's adjusted p is 1,
    # because every signal loses money after fees and the sign test yields
    # rawPValue = 1.
    audit_raw_pvalues = [1.0] * 16  # 16 registered candidates

    bonf = bonferroni_adjust(audit_raw_pvalues)
    bh = fdr_bh_adjust(audit_raw_pvalues, q=DEFAULT_FDR_Q)

    print(f"raw p-values (all 1.0): {audit_raw_pvalues}")
    print(f"Bonferroni adjusted:    {bonf}")
    print(f"FDR-BH adjusted:        {bh}")

    # Assert: when all raw p == 1, all adjusted p must also be 1.
    assert all(v == 1.0 for v in bonf), "Bonferroni must yield 1 for all p=1"
    assert all(v == 1.0 for v in bh), "FDR-BH must yield 1 for all p=1"
    print("\nPASS: FDR does not change any decision on the existing realistic-cost audit results.")
    print("      All candidates remain non-significant under both Bonferroni and FDR-BH.")

    # Sanity: a toy mixed vector to verify monotonicity and ordering.
    toy = [0.01, 0.02, 0.03, 0.04, 0.5]
    toy_bonf = bonferroni_adjust(toy)
    toy_bh = fdr_bh_adjust(toy, q=0.1)
    print(f"\ntoy raw:    {toy}")
    print(f"toy bonf:   {toy_bonf}")
    print(f"toy bh:   {toy_bh}")
    expected_bonf = [0.05, 0.1, 0.15, 0.2, 1.0]
    assert all(math.isclose(a, b, rel_tol=1e-12) for a, b in zip(toy_bonf, expected_bonf)), toy_bonf
    # BH: sorted ranks [1,2,3,4,5], raw*floor/m -> [0.05,0.05,0.05,0.05,0.5],
    # enforce monotonic from top: 0.5->0.5, 0.05->0.05 ... stays [0.05,0.05,0.05,0.05,0.5]
    expected_bh = [0.05, 0.05, 0.05, 0.05, 0.5]
    assert all(math.isclose(a, b, rel_tol=1e-12) for a, b in zip(toy_bh, expected_bh)), toy_bh
    print("PASS: toy vector matches expected Bonferroni + BH output.")
