#!/usr/bin/env python3
"""
Unified Synthetic Filter Module (design + reference implementation)
======================================================================
Based on synthesis review recommendations (/tmp/opencode/synthesis_review.md)
and existing stream-specific pipelines:
  - scripts/onchain_preprocess_design.py  (frequency-threshold)
  - scripts/news_nlp_pipeline.py         (exact-match dedup)
  - scripts/prediction_market_filter.py   (temporal-window + exact duplicate)

Purpose: provide a single configurable interface (`SyntheticFilter`) so
that future feeds (on-chain, news, prediction markets, real BTC hourly,
or any new dataset) can apply synthetic-filter rules consistently rather
than maintaining three separate, inconsistent implementations.

Dataset-to-rule mapping (from synthesis):
------------------------------------------
Dataset type              | Filter config              | Notes
--------------------------|-----------------------------|-------------------------------
On-chain (flow_proxy)     | frequency-threshold         | Drop tuple-patterns dominating
On-chain (market_chart)   | frequency-threshold         | After dedup by ts; hourly resample
Prediction markets        | temporal-window + exact     | 60-min sliding window per market
News (hourly sentiment)   | exact-match                 | Deduplicate by (ts, title) key
Real BTC hourly           | none                        | Clean real data; no synthetic filter
New / unknown feed        | user-configurable           | Combine rules as needed

Usage:
------
    from unified_synthetic_filter import SyntheticFilter, FilterConfig

    cfg = FilterConfig(rule="frequency_threshold", max_ratio=4)
    filt = SyntheticFilter(cfg)
    clean = filt.apply(rows, tuple_key=lambda r: (r["price"], r["action"]))

Rules reference (implemented below):
--------------------------------------
- exact_match: drop rows with identical key; keep first.
- frequency_threshold: after exact-match dedup, drop rows whose tuple-pattern
  count exceeds max(1, len(deduped) // max_ratio).
- temporal_window: within `window_minutes`, drop rows with identical state-key
  (e.g., outcome_prices + yes_bid + volume + spread) per group (e.g., market_id);
  retain earliest per window.
- combined: apply exact_match first, then temporal_window, then frequency_threshold.
  This is the recommended default for unknown synthetic feeds.

The module is intentionally lightweight: it operates on Python dict/list
structures and does not write to dataset files directly. Callers are
responsible for loading JSONL/CSV and persisting cleaned output.
"""
from __future__ import annotations

import json
from collections import Counter
from dataclasses import dataclass, field
from typing import Callable, List, Dict, Any, Optional, Tuple
import statistics


@dataclass
class FilterConfig:
    """Configuration for synthetic-filter rules."""
    # Primary rule selection. One of:
    #   "none", "exact_match", "frequency_threshold",
    #   "temporal_window", "combined"
    rule: str = "none"

    # --- exact_match ---
    # Key extractor for exact-match dedup. If None, uses tuple(row.items()).
    exact_key: Optional[Callable[[Dict], Any]] = None

    # --- frequency_threshold ---
    # Drop patterns whose count > max(1, len(deduped) // max_ratio)
    max_ratio: int = 4  # denominator; i.e., > len/4 is synthetic
    tuple_key: Optional[Callable[[Dict], Any]] = None  # pattern extractor

    # --- temporal_window ---
    # Sliding window in minutes. Drop duplicate state-key within window.
    window_minutes: int = 60
    group_key: Optional[Callable[[Dict], Any]] = None  # e.g., market_id
    state_key: Optional[Callable[[Dict], Any]] = None  # e.g., (prices, volume)
    timestamp_key: Optional[Callable[[Dict], float]] = lambda r: r.get("_cached_at", r.get("ts", 0))

    # --- combined (applies exact -> temporal -> frequency, in sequence) ---
    # Combined inherits the individual params above; set them explicitly.


class SyntheticFilter:
    """Unified synthetic-filter engine."""

    def __init__(self, config: Optional[FilterConfig] = None):
        self.cfg = config or FilterConfig()

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------
    def apply(
        self,
        rows: List[Dict[str, Any]],
        tuple_key: Optional[Callable[[Dict], Any]] = None,
        group_key: Optional[Callable[[Dict], Any]] = None,
        state_key: Optional[Callable[[Dict], Any]] = None,
        exact_key: Optional[Callable[[Dict], Any]] = None,
    ) -> List[Dict[str, Any]]:
        """
        Apply the configured synthetic filter to a list of row dicts.

        Args:
            rows: list of dictionaries representing dataset observations.
            tuple_key: optional override for pattern extraction (frequency_threshold).
            group_key: optional override for grouping (temporal_window).
            state_key: optional override for identity within group (temporal_window).
            exact_key: optional override for exact-match dedup key.

        Returns:
            Filtered list of rows (original dict objects preserved; no mutation).
        """
        rule = self.cfg.rule

        if rule == "none":
            return list(rows)

        if rule == "exact_match":
            return self._exact_match(rows, exact_key or self.cfg.exact_key)

        if rule == "frequency_threshold":
            return self._frequency_threshold(
                rows, tuple_key or self.cfg.tuple_key
            )

        if rule == "temporal_window":
            return self._temporal_window(
                rows,
                group_key or self.cfg.group_key,
                state_key or self.cfg.state_key,
                timestamp_key=self.cfg.timestamp_key,
                window_minutes=self.cfg.window_minutes,
            )

        if rule == "combined":
            return self._combined(
                rows,
                tuple_key=tuple_key or self.cfg.tuple_key,
                group_key=group_key or self.cfg.group_key,
                state_key=state_key or self.cfg.state_key,
                exact_key=exact_key or self.cfg.exact_key,
            )

        raise ValueError(f"Unknown filter rule: {rule}")

    # ------------------------------------------------------------------
    # Rule implementations
    # ------------------------------------------------------------------
    def _exact_match(
        self, rows: List[Dict], key_fn: Optional[Callable] = None
    ) -> List[Dict]:
        """
        Drop rows with identical exact-match keys; retain first occurrence.
        Default key = tuple(sorted(row.items())) if no key_fn given.
        This mirrors the news NLP pipeline: dedup by (ts, title).
        """
        if key_fn is None:
            key_fn = lambda r: (r.get("ts", r.get("_cached_at", 0)), r.get("title", ""))

        seen = set()
        clean = []
        for r in rows:
            k = key_fn(r)
            if k in seen:
                continue
            seen.add(k)
            clean.append(r)
        return clean

    def _frequency_threshold(
        self, rows: List[Dict], tuple_key_fn: Optional[Callable] = None
    ) -> List[Dict]:
        """
        1. Dedup by exact tuple-pattern identity (optional intermediate step).
        Actually, the synthesis recommendation for on-chain is:
          - Dedup by ts first (optional, caller may have done it).
          - Compute counts of tuple-pattern (e.g., 5-tuple of price/action/confidence...)
          - Drop patterns with count > max(1, len(deduped) // max_ratio)
        We implement the frequency drop directly; exact-match is separate.
        """
        if tuple_key_fn is None:
            # Default for on-chain flow_proxy: synthetic 5-tuple
            tuple_key_fn = lambda r: (
                r.get("current_price"),
                r.get("volume_anomaly"),
                r.get("price_trend"),
                r.get("confidence"),
                r.get("action"),
            )

        counts = Counter(tuple_key_fn(r) for r in rows)
        threshold = max(1, len(rows) // self.cfg.max_ratio)
        clean = [r for r in rows if counts.get(tuple_key_fn(r), 0) <= threshold]
        return clean

    def _temporal_window(
        self,
        rows: List[Dict],
        group_key_fn: Optional[Callable],
        state_key_fn: Optional[Callable],
        timestamp_key: Callable = lambda r: r.get("_cached_at", r.get("ts", 0)),
        window_minutes: int = 60,
    ) -> List[Dict]:
        """
        Sliding-window duplicate removal:
          - Group by group_key (e.g., market_id).
          - Within each group, sort by timestamp.
          - Compare state_key (e.g., outcome_prices + yes_bid + volume + spread).
          - If identical state_key appears within `window_minutes` of the
            most recent retained row for that group, drop it.
          - Otherwise retain it and update last-retained timestamp.
        This mirrors prediction_market_filter.py logic.
        """
        if group_key_fn is None:
            group_key_fn = lambda r: r.get("market_id", r.get("group", "default"))
        if state_key_fn is None:
            # Default for prediction-market synthetic duplicates
            def default_state_key(r):
                return (
                    json.dumps(r.get("outcome_prices"), sort_keys=True, default=str),
                    r.get("yes_bid"),
                    r.get("volume"),
                    r.get("spread"),
                )
            state_key_fn = default_state_key

        # Sort globally by group then timestamp for deterministic processing
        sorted_rows = sorted(
            rows,
            key=lambda r: (group_key_fn(r), timestamp_key(r)),
        )

        last_by_group: Dict[Any, Tuple[float, Any, Dict]] = {}
        retained: List[Dict] = []

        for r in sorted_rows:
            g = group_key_fn(r)
            ts = timestamp_key(r)
            s = state_key_fn(r)
            prev = last_by_group.get(g)
            if prev is None:
                last_by_group[g] = (ts, s, r)
                retained.append(r)
            else:
                prev_ts, prev_s, prev_r = prev
                # Within window AND identical state = synthetic duplicate
                if (ts - prev_ts) <= window_minutes * 60 and s == prev_s:
                    # Skip synthetic duplicate; keep earliest (prev_r stays)
                    continue
                else:
                    # Different state or outside window: retain
                    last_by_group[g] = (ts, s, r)
                    retained.append(r)
        return retained

    def _combined(
        self,
        rows: List[Dict],
        tuple_key=None,
        group_key=None,
        state_key=None,
        exact_key=None,
    ) -> List[Dict]:
        """
        Combined pipeline (recommended for new/unknown feeds):
          1. exact-match dedup
          2. temporal-window duplicate removal
          3. frequency-threshold synthetic-block removal
        Each stage feeds the output of the previous stage.
        """
        stage1 = self._exact_match(rows, exact_key or self.cfg.exact_key)
        stage2 = self._temporal_window(
            stage1,
            group_key or self.cfg.group_key,
            state_key or self.cfg.state_key,
            timestamp_key=self.cfg.timestamp_key,
            window_minutes=self.cfg.window_minutes,
        )
        stage3 = self._frequency_threshold(
            stage2,
            tuple_key=tuple_key or self.cfg.tuple_key,
        )
        return stage3

    # ------------------------------------------------------------------
    # Statistical outlier detection (new)
    # ------------------------------------------------------------------
    NUMERICAL_FIELDS = [
        "current_price", "volume_anomaly", "price_trend", "confidence",
        "yes_bid", "volume", "spread", "liquidity_score",
    ]

    def statistical_outlier_filter(
        self,
        rows: List[Dict[str, Any]],
        fields: Optional[List[str]] = None,
        z_threshold: float = 3.0,
        iqr_factor: float = 1.5,
        flag_only: bool = True,
    ) -> List[Dict[str, Any]]:
        """
        Compute z-scores or IQR for numerical fields and flag extreme outliers
        rather than removing them blindly.
        Adds `_statistical_outlier_flags` dict to each row with details.
        """
        target_fields = fields or self.NUMERICAL_FIELDS
        flagged_rows = []
        # Gather values per field
        field_values: Dict[str, List[float]] = {f: [] for f in target_fields}
        valid_indices: Dict[str, List[int]] = {f: [] for f in target_fields}
        for idx, r in enumerate(rows):
            for f in target_fields:
                val = r.get(f)
                if isinstance(val, (int, float)) and val is not None:
                    field_values[f].append(float(val))
                    valid_indices[f].append(idx)

        # Compute statistics
        stats: Dict[str, Dict[str, float]] = {}
        for f in target_fields:
            vals = field_values[f]
            if len(vals) < 2:
                stats[f] = {"mean": 0.0, "std": 0.0, "q1": 0.0, "q3": 0.0, "iqr": 0.0}
                continue
            mean = statistics.mean(vals)
            std = statistics.stdev(vals) if len(vals) > 1 else 0.0
            sorted_vals = sorted(vals)
            q1_idx = int(len(sorted_vals) * 0.25)
            q3_idx = int(len(sorted_vals) * 0.75)
            q1 = sorted_vals[q1_idx] if q1_idx < len(sorted_vals) else sorted_vals[0]
            q3 = sorted_vals[q3_idx] if q3_idx < len(sorted_vals) else sorted_vals[-1]
            iqr = q3 - q1 if q3 >= q1 else 1e-9
            stats[f] = {"mean": mean, "std": std, "q1": q1, "q3": q3, "iqr": iqr}

        # Evaluate each row
        for idx, r in enumerate(rows):
            flags = {}
            for f in target_fields:
                val = r.get(f)
                if not isinstance(val, (int, float)) or val is None:
                    continue
                s = stats.get(f, {})
                std = s.get("std", 0.0)
                mean = s.get("mean", 0.0)
                iqr = s.get("iqr", 1e-9)
                q1 = s.get("q1", 0.0)
                q3 = s.get("q3", 0.0)
                z_score = (val - mean) / std if std > 0 else 0.0
                flags[f] = {
                    "value": val,
                    "z_score": z_score,
                    "iqr_lower": q1 - iqr_factor * iqr,
                    "iqr_upper": q3 + iqr_factor * iqr,
                    "z_extreme": abs(z_score) > z_threshold,
                    "iqr_extreme": val < (q1 - iqr_factor * iqr) or val > (q3 + iqr_factor * iqr),
                    "outlier": (abs(z_score) > z_threshold) or (val < (q1 - iqr_factor * iqr) or val > (q3 + iqr_factor * iqr)),
                }
            # Attach flags to a shallow copy of row to avoid mutating original
            tagged = dict(r)
            tagged["_statistical_outlier_flags"] = flags
            flagged_rows.append(tagged)
        return flagged_rows

    # ------------------------------------------------------------------
    # Partial array loss handling (new)
    # ------------------------------------------------------------------
    ARRAY_KEYS = ["prices", "market_caps", "total_volumes"]

    def partial_array_handler(
        self,
        rows: List[Dict[str, Any]],
        action: str = "tag",
        array_keys: Optional[List[str]] = None,
        interpolate: bool = False,
    ) -> List[Dict[str, Any]]:
        """
        For market_chart_* clean files, detect missing nested arrays
        (prices / market_caps / total_volumes) inside `data`.
        `action` can be:
          - "tag": add `_partial_array_tag` with missing arrays
          - "exclude": drop rows with any missing array
          - "interpolate": copy previous complete array for missing keys
        """
        keys = array_keys or self.ARRAY_KEYS
        result = []
        prev_complete = {}
        for r in rows:
            data = r.get("data", {}) if isinstance(r.get("data"), dict) else {}
            missing = []
            present = {}
            for k in keys:
                arr = data.get(k) if isinstance(data, dict) else None
                if isinstance(arr, list) and len(arr) > 0:
                    present[k] = arr
                else:
                    missing.append(k)
            # Keep previous complete arrays for interpolation
            if not missing:
                prev_complete = dict(present)
            tagged = dict(r)
            if action == "exclude" and missing:
                continue
            if action == "interpolate" and missing:
                # For missing arrays, attempt interpolation from previous complete
                new_data = dict(data) if isinstance(data, dict) else {}
                for k in missing:
                    if k in prev_complete:
                        new_data[k] = prev_complete[k]
                    else:
                        new_data[k] = []
                tagged["data"] = new_data
                tagged["_partial_array_tag"] = {
                    "interpolated": [k for k in missing if k in prev_complete],
                    "empty": [k for k in missing if k not in prev_complete],
                    "missing_before_interpolate": missing,
                }
            elif action == "tag" or missing:
                tagged["_partial_array_tag"] = {
                    "missing_arrays": missing,
                    "present_arrays": list(present.keys()),
                    "action": action,
                }
            else:
                tagged["_partial_array_tag"] = {"missing_arrays": [], "present_arrays": list(present.keys()), "action": action}
            result.append(tagged)
        return result

    # ------------------------------------------------------------------
    # Epoch standardization / validation (new)
    # ------------------------------------------------------------------
    def epoch_validator(
        self,
        rows: List[Dict[str, Any]],
        timestamp_keys: Optional[List[str]] = None,
        nested_array_keys: Optional[List[str]] = None,
        ms_threshold: float = 1e10,
    ) -> List[Dict[str, Any]]:
        """
        Ensure all timestamp fields use consistent sec epoch (not mixed ms/sec).
        Converts ms to sec where needed; validates consistency.
        Returns rows with standardized `ts`, `_cached_at`, and nested array timestamps.
        Adds `_epoch_validation` info dict.
        """
        ts_keys = timestamp_keys or ["ts", "_cached_at"]
        nested_keys = nested_array_keys or self.ARRAY_KEYS
        validated = []
        for r in rows:
            new_row = dict(r)
            validation = {"converted": [], "mixed_units_detected": False, "errors": []}
            # Check top-level timestamp keys
            for k in ts_keys:
                val = new_row.get(k)
                if isinstance(val, (int, float)) and val is not None:
                    if val > ms_threshold:
                        new_row[k] = val / 1000.0
                        validation["converted"].append(f"{k}:ms->sec")
            # Check nested arrays inside data (e.g., prices: [[ms, val], ...])
            data = new_row.get("data", {}) if isinstance(new_row.get("data"), dict) else {}
            new_data = dict(data)
            for arr_key in nested_keys:
                arr = new_data.get(arr_key)
                if isinstance(arr, list) and len(arr) > 0:
                    converted_inner = False
                    new_arr = []
                    for point in arr:
                        if isinstance(point, list) and len(point) >= 1:
                            ts_point = point[0]
                            if isinstance(ts_point, (int, float)) and ts_point > ms_threshold:
                                new_point = [ts_point / 1000.0] + point[1:]
                                new_arr.append(new_point)
                                converted_inner = True
                            else:
                                new_arr.append(point)
                        else:
                            new_arr.append(point)
                    if converted_inner:
                        new_data[arr_key] = new_arr
                        validation["converted"].append(f"data.{arr_key}:inner_ms->sec")
            if validation["converted"]:
                new_row["data"] = new_data
            new_row["_epoch_validation"] = validation
            validated.append(new_row)
        return validated


# ------------------------------------------------------------------
# Convenience factory functions mapped to dataset types
# ------------------------------------------------------------------

def filter_for_onchain(rows: List[Dict], tuple_key_fn: Optional[Callable] = None) -> List[Dict]:
    """On-chain synthetic filter: frequency-threshold on tuple-patterns."""
    cfg = FilterConfig(rule="frequency_threshold", tuple_key=tuple_key_fn)
    return SyntheticFilter(cfg).apply(rows, tuple_key=tuple_key_fn)


def filter_for_news(rows: List[Dict]) -> List[Dict]:
    """News synthetic filter: exact-match dedup by (ts, title)."""
    cfg = FilterConfig(
        rule="exact_match",
        exact_key=lambda r: (r.get("ts", r.get("_cached_at", 0)), r.get("title", "")),
    )
    return SyntheticFilter(cfg).apply(rows, exact_key=cfg.exact_key)


def filter_for_prediction_markets(rows: List[Dict]) -> List[Dict]:
    """Prediction-market filter: temporal identity window (60-min) + exact duplicate removal.
    Note: the existing pipeline does both implicitly; here we model it as temporal_window
    on top of exact-match. For strict equivalence, run combined with appropriate keys.
    """
    cfg = FilterConfig(
        rule="temporal_window",
        group_key=lambda r: r.get("market_id", r.get("platform", "")),
        state_key=lambda r: (
            json.dumps(r.get("outcome_prices"), sort_keys=True, default=str),
            r.get("yes_bid"),
            r.get("volume"),
            r.get("spread"),
        ),
        window_minutes=60,
    )
    return SyntheticFilter(cfg).apply(
        rows,
        group_key=cfg.group_key,
        state_key=cfg.state_key,
    )


def filter_for_real_btc_hourly(rows: List[Dict]) -> List[Dict]:
    """Real hourly BTC data requires no synthetic filter."""
    cfg = FilterConfig(rule="none")
    return SyntheticFilter(cfg).apply(rows)


def filter_combined_for_unknown(rows: List[Dict], **kwargs) -> List[Dict]:
    """Combined filter for unknown/new synthetic feeds."""
    cfg = FilterConfig(rule="combined", **kwargs)
    return SyntheticFilter(cfg).apply(
        rows,
        tuple_key=kwargs.get("tuple_key"),
        group_key=kwargs.get("group_key"),
        state_key=kwargs.get("state_key"),
        exact_key=kwargs.get("exact_key"),
    )


# ------------------------------------------------------------------
# Self-test / validation (does NOT write dataset files)
# ------------------------------------------------------------------

def _self_check():
    """Quick sanity checks demonstrating each rule behavior."""
    # Example synthetic on-chain rows
    synthetic_onchain = [
        {"ts": 1000, "current_price": 102, "volume_anomaly": 1, "price_trend": 0.1, "confidence": 0.36, "action": "BUY"},
        {"ts": 1001, "current_price": 102, "volume_anomaly": 1, "price_trend": 0.1, "confidence": 0.36, "action": "BUY"},
        {"ts": 1002, "current_price": 100.5, "volume_anomaly": 0, "price_trend": 0.0, "confidence": 0.0, "action": "HOLD"},
    ] * 5  # 15 rows; each pattern count = 5; threshold = max(1, 15//4=3) => synthetic dropped
    # Add 2 outlier rows with unique patterns (should survive)
    synthetic_onchain += [
        {"ts": 1010, "current_price": 99.0, "volume_anomaly": 2, "price_trend": -0.5, "confidence": 0.8, "action": "SELL"},
        {"ts": 1015, "current_price": 105.0, "volume_anomaly": 3, "price_trend": 0.9, "confidence": 0.9, "action": "BUY"},
    ]

    result = filter_for_onchain(synthetic_onchain)
    # 15 synthetic rows dropped (count 5 > threshold 3); 2 unique outliers retained
    assert len(result) == 2, f"Expected 2 survivors (outliers only), got {len(result)}"

    # Example news dedup
    news_rows = [
        {"ts": 3600, "title": "BTC hits new high"},
        {"ts": 3600, "title": "BTC hits new high"},  # duplicate
        {"ts": 3600, "title": "ETH upgrade announced"},
    ]
    result = filter_for_news(news_rows)
    assert len(result) == 2, f"Expected 2 after exact-match dedup, got {len(result)}"

    # Example temporal window
    pm_rows = [
        {"market_id": "M1", "_cached_at": 0, "outcome_prices": {"YES": 0.5}, "yes_bid": 0.5, "volume": 100, "spread": 0.01},
        {"market_id": "M1", "_cached_at": 30, "outcome_prices": {"YES": 0.5}, "yes_bid": 0.5, "volume": 100, "spread": 0.01},  # 30 min -> duplicate
        {"market_id": "M1", "_cached_at": 90, "outcome_prices": {"YES": 0.6}, "yes_bid": 0.6, "volume": 120, "spread": 0.01},  # 60+ min, different state -> keep
    ]
    result = filter_for_prediction_markets(pm_rows)
    assert len(result) == 2, f"Expected 2 after temporal window, got {len(result)}"

    print("SyntheticFilter self-check passed.")


if __name__ == "__main__":
    _self_check()
