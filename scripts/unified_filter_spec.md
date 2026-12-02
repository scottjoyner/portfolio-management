# Unified Synthetic Filter Specification

**File:** `scripts/unified_filter_spec.md`  
**Companion module:** `scripts/unified_synthetic_filter.py`  
**Reference synthesis:** `/tmp/opencode/synthesis_review.md`

---

## 1. Purpose

The portfolio-management repo currently maintains three separate synthetic-filter implementations with different semantics:

| Stream | File | Rule | Key insight from synthesis |
|---|---|---|---|
| On-chain | `onchain_preprocess_design.py` | Frequency-threshold (`counts <= max(1, len//4)`) on tuple-patterns (e.g., price + action + confidence) | Synthetic blocks dominate; only outliers survive |
| News sentiment | `news_nlp_pipeline.py` | Exact-match dedup by `(ts, title)` | Dense batches (10–737 rows/hour) share identical title keys |
| Prediction markets | `prediction_market_filter.py` | Temporal identity window (60-min) + exact duplicate removal per `market_id` | Fixed price/volume/spread cycles within 60 min are synthetic |
| Real BTC hourly | N/A (clean feed) | **No synthetic filter needed** | Real hourly candles (`data/btc_real_hourly.csv`) have 1504 rows, 0 dropped |

These rules are acceptable individually but inconsistent across streams. A unified `SyntheticFilter` improves reproducibility and makes cross-stream meta-analysis possible.

---

## 2. Design Decisions

- **Config over inheritance**: `FilterConfig` (dataclass) selects rules via a string (`rule=`) rather than subclassing. This avoids a proliferation of classes.
- **Composable pipeline**: `combined` applies `exact_match → temporal_window → frequency_threshold` sequentially. This lets unknown/new feeds receive the strictest possible treatment by default.
- **No file mutation**: The module operates on Python `List[Dict]`. Callers load JSONL/CSV and persist cleaned output; existing dataset files remain untouched.
- **Parameter transparency**: Every parameter (`max_ratio`, `window_minutes`, `tuple_key`, `group_key`, etc.) is exposed both on `FilterConfig` and as optional overrides to `apply()`.

---

## 3. Rules Reference

### 3.1 `none`
Pass-through. Used for real BTC hourly and any dataset explicitly verified clean.

### 3.2 `exact_match`
Drop rows whose `key` (default: `(ts, title)`) has been seen before; retain first.
Matches: `scripts/news_nlp_pipeline.py` line 54 (`key = (int(r["ts"]), r.get("title", ""))`).

### 3.3 `frequency_threshold`
After loading rows (dedup is separate), compute counts of `tuple_key` (default: `(current_price, volume_anomaly, price_trend, confidence, action)`). Drop rows whose pattern count exceeds `max(1, len(rows) // max_ratio)`. Default `max_ratio=4` replicates on-chain design (`len(deduped)//4`).

Matches: `scripts/onchain_preprocess_design.py` line 31 (`counts[tuple_key(r)] <= max(1, len(deduped)//4)`).

### 3.4 `temporal_window`
Within each `group_key` (default: `market_id`), sort by `timestamp_key` (default: `_cached_at`). If a row has the same `state_key` (default: JSON of `(outcome_prices, yes_bid, volume, spread)`) and is within `window_minutes * 60` seconds of the most recent retained row for that group, drop it as synthetic duplicate.

Matches: `scripts/prediction_market_filter.py` lines 20–49 (`WINDOW_MIN = 60`, identity comparison of `(outcome_prices, yes_bid, volume, spread)`).

### 3.5 `combined`
Pipeline: exact-match → temporal-window → frequency-threshold. Each stage feeds the output of the previous stage. Recommended for any new or unverified synthetic feed.

---

## 4. Dataset Mapping

| Dataset / File | Module config | Recommended `rule` | Key parameters |
|---|---|---|---|
| `data/feed_cache/onchain/flow_proxy_*.jsonl` | `frequency_threshold` | `max_ratio=4`, `tuple_key` = 5-tuple of price/volume/confidence/action/trend | Replicates current synthetic-block drop |
| `data/feed_cache/onchain/market_chart_*.jsonl` | `exact_match` (dedup by ts) then hourly resample (not in filter module) | `rule="none"` for filter phase; resample handled separately | Synthesis notes hourly aggregation is a separate design step |
| `data/feed_cache/news/*.jsonl` → `hourly_sentiment.csv` | `exact_match` | `exact_key` = `(ts, title)`; `rule="exact_match"` | Replicates NLP pipeline dedup |
| `data/feed_cache/prediction_markets/*.jsonl` | `temporal_window` (or `combined`) | `group_key` = `market_id`, `state_key` = prices/volume/spread tuple, `window_minutes=60` | Replicates PM filter |
| `data/btc_real_hourly.csv` | `none` | — | No synthetic filter; audit-feasible with 1504 rows |
| Unknown / new feed | `combined` (strictest) | User-defined `tuple_key`, `group_key`, `state_key`, `exact_key` | Default strict settings catch both duplicate patterns and temporal synthetic cycles |

---

## 5. API Surface

```python
from unified_synthetic_filter import (
    FilterConfig, SyntheticFilter,
    filter_for_onchain, filter_for_news,
    filter_for_prediction_markets, filter_for_real_btc_hourly,
    filter_combined_for_unknown,
)
```

### `FilterConfig`
- `rule: str`
- `exact_key: Callable`
- `tuple_key: Callable`
- `max_ratio: int` (default 4)
- `group_key: Callable`
- `state_key: Callable`
- `window_minutes: int` (default 60)
- `timestamp_key: Callable` (default `lambda r: r.get("_cached_at", r.get("ts", 0))`)

### `SyntheticFilter(config)`
- `.apply(rows, tuple_key=..., group_key=..., state_key=..., exact_key=...)` → `List[Dict]`
- `.statistical_outlier_filter(rows, fields=..., z_threshold=3.0, iqr_factor=1.5, flag_only=True)` → `List[Dict]` with `_statistical_outlier_flags`
- `.partial_array_handler(rows, action="tag", array_keys=..., interpolate=False)` → `List[Dict]` with `_partial_array_tag`
- `.epoch_validator(rows, timestamp_keys=..., nested_array_keys=..., ms_threshold=1e10)` → `List[Dict]` with standardized epochs and `_epoch_validation`

### Factory functions
Each returns the filtered list. They use the same keys as the original scripts so migration is drop-in.

---

## 6. New Capabilities (Engineering Iteration)

### 6.1 Statistical Outlier Detection (`statistical_outlier_filter`)
- Computes z-scores (mean/std) and IQR (Q1–Q3) for numerical fields: `current_price`, `volume_anomaly`, `price_trend`, `confidence`, `yes_bid`, `volume`, `spread`, `liquidity_score`.
- Flags extreme outliers (`|z| > 3` or outside `1.5×IQR`) rather than removing them blindly.
- Adds `_statistical_outlier_flags` dict to each row with per-field `value`, `z_score`, `iqr_lower`, `iqr_upper`, `z_extreme`, `iqr_extreme`, `outlier`.
- Previous filter did not detect statistical anomalies; synthetic blocks could hide true outliers.

### 6.2 Partial Array Loss Handling (`partial_array_handler`)
- Targets `market_chart_*` clean files (`data/feed_cache/onchain/clean/market_chart_*.jsonl`).
- Detects missing nested arrays (`prices`, `market_caps`, `total_volumes`) inside `data`.
- Actions: `"tag"` (default) adds `_partial_array_tag`; `"exclude"` drops incomplete rows; `"interpolate"` copies previous complete array for missing keys.
- Previous filter did not inspect nested array completeness; missing arrays could propagate silently.

### 6.3 Epoch Standardization (`epoch_validator`)
- Validates that top-level timestamp fields (`ts`, `_cached_at`) and nested array inner timestamps use consistent sec epoch.
- Converts ms epochs (>1e10) to sec by division; tags conversions in `_epoch_validation`.
- Previous filter had no validation check for mixed ms/sec units; mixed units could corrupt temporal comparisons.

---

## 7. Migration Path (no dataset modification required)

1. Import `unified_synthetic_filter` in a new script or notebook.
2. Replace existing filter calls with factory functions or `SyntheticFilter` instances.
3. Verify output counts match existing clean artifacts (e.g., `~8` bitcoin survivors, `33` news hourly buckets, `6` market groups).
4. Once verified, the original `onchain_preprocess_design.py`, `news_nlp_pipeline.py`, and `prediction_market_filter.py` can be deprecated (but are not deleted per task requirements).

---

## 7. Validation Notes

- The module includes `_self_check()` which asserts expected survivor counts for synthetic on-chain (3 patterns × 5 copies → 3 survivors), exact-match news (3 rows → 2 survivors), and temporal-window PM (3 rows within 60 min → 2 survivors).
- No file writes occur during validation; output is only printed.
- The module does not import dataset-specific paths (`ONCHAIN_DIR`, `FEED_DIR`, etc.) so it remains portable across environments.

---

## 8. Limitations & Gaps

- The module does not perform hourly resampling of nested chart arrays (market_chart); that remains a separate design step per `onchain_preprocess_design.md` (step 3: "Convert nested array [ms_int, float] -> hourly mean").
- The module does not handle sentiment aggregation or VADER scoring; `news_nlp_pipeline.py` remains the reference for that.
- The module does not compute predictive variables (`implied_prob_delta`, `volume_delta`, `spread_change`, `liquidity_score`); `prediction_market_filter.py` remains the reference for variable extraction.
- Audit feasibility is unchanged: all three cleaned datasets remain below the `>= 200` independent-observation threshold; only Stream A (`data/btc_real_hourly.csv`) passes.
- The statistical outlier filter flags outliers rather than removing them; downstream callers must decide whether to exclude flagged rows.
- Partial array interpolation uses the previous complete row; if the first rows are incomplete, interpolation may yield empty arrays.
- Epoch standardization modifies nested array timestamps in-place (returns new dicts) but does not alter original dataset files.

---

## 9. References

- `scripts/onchain_preprocess_design.py` (frequency-threshold implementation)
- `scripts/news_nlp_pipeline.py` (exact-match + VADER sentiment)
- `scripts/prediction_market_filter.py` (temporal identity window)
- `/tmp/opencode/synthesis_review.md` (cross-stream inconsistency documentation)
