# Engineering Iteration Proposals — Audit Framework & Pipeline

Generated: 2026-10-09
Scope: scripts/unified_synthetic_filter.py, scripts/audit_policy_manifest.json, scripts/run-signal-existence-audit.mjs, tests/*

---

## Current State (verified)

| Artifact | Status | Notes |
|---|---|---|
| `unified_synthetic_filter.py` | Basic class; frequency/duplicate only; no statistical outlier detection; partial array loss in market charts not handled; epoch conversion not standardized (ms vs sec). | `_self_check()` passes. No dedicated tests. |
| `audit_policy_manifest.json` | 5 stream policies defined (`single_symbol`, `cross_sectional_51`, `news_sentiment`, `onchain_future`, `prediction_market_future`). Family size fixed (`maxCandidateTrials`). Bonferroni only (`familywiseAlpha=0.05`). No FDR, no bootstrap CI. | JSON loads; referenced by audit framework. |
| `run-signal-existence-audit.mjs` | Existing audit framework; DEFAULT_POLICY (`maxCandidateTrials=20`, `familywiseAlpha=0.05`, `dependenceBlockSize=5`). Controls verified (15/15 test pass). | Runtime ~1.1s for 51 symbols. |
| `tests/signal-existence-audit.test.mjs` | Passes 15/15. | Pins replication against `selection_bias.py`. |
| `tests/decision-classifier-replay.test.mjs` | Passes 18/18. | Replay framework intact. |
| `tests/test_dashboard_state_paths.py` | 4 passed with teardown fixtures. | State isolation verified. |
| `tests/fixtures/selection-bias-conformance.json` | Present. | Fixture for bias replication. |
| `market_chart_*_hourly.jsonl` | Non-empty (aggregation fix applied). | Nested arrays (ms epoch) still require hourly resample + epoch standardization per `onchain_preprocess_design.md`. |

## Scientific / Data Findings That Affect Iterations

- **Audit infeasible for current synthetic streams**: `news_sentiment` (N=33, requires ≥200); `onchain_future` (<60 independent observations after synthetic filtering); `prediction_market_future` (not executed). Only `single_symbol` (real BTC hourly, 1504 rows) reaches inference threshold.
- **No significant candidates found**: All audit passes report control behavior correct (`control_oracle_sign` passes; others fail) but no signal survives multiplicity correction (`winners.length === 0`). Adding FDR/bootstrap will not change this outcome; it only changes the correction method.
- **Synthetic linear arrays**: On-chain `market_chart` files contain nearly identical nested arrays (only last point shifts). Statistical outlier detection is valid, but the underlying data is synthetic, so any outlier method will still yield <30 independent observations—far below audit threshold.

---

## Proposed Iterations

### 1. Improve `unified_synthetic_filter.py` — Statistical Outlier Detection + Partial Array Handling + Epoch Standardization

**What:**
- Replace/simple frequency-threshold with statistical outlier detection (e.g., z-score / IQR-based removal rather than fixed `max_ratio=4`).
- Handle partial array loss in `market_chart` nested arrays: detect truncated arrays (`len(array) < expected_length`) and either drop or interpolate rather than silently processing partial data.
- Standardize epoch conversion: enforce UTC seconds (`ts` integer) across `flow_proxy` (sec) and `market_chart` (ms) before filtering.

**Feasibility:** HIGH  
**Estimated Effort:** MEDIUM (new statistical methods + array validation + epoch normalization; no external dependencies).  
**Blocked by scientific findings?** NO. Scientific findings confirm synthetic data has low variance, but statistical filtering is still a valid engineering improvement for future real feeds.  
**Blocked by missing artifacts?** NO. Module exists; spec (`unified_filter_spec.md`) defines API. Only missing dedicated tests.

---

### 2. Refine `audit_policy_manifest.json` — Dynamic Family Size + FDR Alternative + Bootstrap Confidence Intervals

**What:**
- Replace fixed `maxCandidateTrials` with dynamic family size calculation (`maxCandidateTrials` computed from registered predictive variables per stream, not reserve budget).
- Add `benjamini_hochberg_fdr` as alternative correction to Bonferroni (`familywiseAlpha` remains 0.05; FDR `q` configurable, default 0.05).
- Add bootstrap confidence intervals for per-candidate net return (`totalNetReturnUsd`) and win rate, using block-bootstrap over walk-forward folds.

**Feasibility:** MEDIUM  
**Estimated Effort:** MEDIUM (manifest JSON extension is straightforward; FDR requires `scipy` or pure-Python implementation; bootstrap CI requires fold-level resampling logic).  
**Blocked by scientific findings?** PARTIALLY. Scientific findings (no significant candidates, N too small for most streams) mean FDR/bootstrap results will still be null/non-significant. Refinement is safe but will not produce new actionable findings until real data replaces synthetic feeds.  
**Blocked by missing artifacts?** NO. Manifest exists and references audit framework. Only missing: no executed `onchain_future` or `prediction_market_future` audits to populate dynamic family sizes.

---

### 3. Pipeline Integration — `run_full_audit_pipeline.mjs` (Cleaning → Audit → Comparison Across All Streams)

**What:**
- Create single entry-point script that runs `SyntheticFilter.apply()` (by dataset type) → `runAudit()` (cost-free + realistic-cost passes) → `reserveSweep()` → cross-stream comparison (pool results, report family-wise significance, output unified scorecard).
- Automate dataset loading for all 5 manifest streams (with graceful skip when `minRowsRequired` not met).

**Feasibility:** MEDIUM (script creation is straightforward).  
**Estimated Effort:** LARGE (requires wiring all stream loaders, error handling for infeasible streams, unified output format, and end-to-end validation).  
**Blocked by scientific findings?** YES — PARTIALLY BLOCKED. All current synthetic streams (`onchain_future`, `prediction_market_future`, `news_sentiment`) fail the observation threshold (`minRowsRequired=200`). Running the pipeline end-to-end will skip or fail these streams, leaving only `single_symbol`. This is a valid scientific limitation, not a code bug, but it means the pipeline cannot demonstrate multi-stream comparison today.  
**Blocked by missing artifacts?** YES — PARTIALLY BLOCKED. `onchain_future` and `prediction_market_future` audits have never been executed (future streams); no real dataset files satisfy `min_rows` for them. `news_sentiment` dataset is below threshold (`N=33`). Without real or augmented data, the pipeline entry-point will produce partial results.

---

## Alternative / Supplementary Note

- **Performance optimization (Option 5)**: Parallel processing for 51-symbol audit (~1.1s → target <0.4s via worker threads or Rust batch evaluation). Feasibility HIGH, effort SMALL. Not blocked by any scientific finding; purely engineering. Recommended as quick win if any of the above are deferred.

---

## Recommendation

- **Proceed with Iteration 1** (high feasibility, improves synthetic filter for future real feeds).  
- **Proceed cautiously with Iteration 2** (medium feasibility; improves statistical rigor but will not change null findings until data quality improves).  
- **Defer or scope Iteration 3** (pipeline integration) until scientific data gaps are resolved (real on-chain/news feeds with N≥200) or the pipeline is explicitly designed to handle empty/infeasible streams without failure. If created now, it should include graceful skip logic (`if rows < min_rows: skip with reason`) rather than hard failure.
