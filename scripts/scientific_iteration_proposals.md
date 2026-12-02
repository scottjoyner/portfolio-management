Scientific Iteration Proposals — Audit Framework
===============================================
Status: null confirmed across single-symbol (BTC-USD 1h, 2326 bars),
cross-sectional 51-symbol (1h, 3600s), real hourly BTC replication (1504 rows,
May 16–Jul 17), sentiment (33 rows, <200 infeasible), onchain (<60 obs,
infeasible), prediction markets (~6 groups, infeasible).

Data inventory (data/feed_cache/coinbase_candles/):
- BTC-USD: 3600 (2391 rows), 21600 (350), 86400 (432). No 300s.
- ETH-USD: same granularities; 3600=1626, 21600=350, 86400=1.
- SOL-USD: 3600=1623, 86400=1.
- ZEC-USD: 3600=1545, 21600=350.
- OXT-USD: 300 (350), 60 (350), 3600 (351), 21600 (350), 86400 (350).
- Most symbols: 3600 only (~350–1600 rows).
Audit replication requires >=300 rows; walk-forward folds need trainSize=400,
testSize=481 (default from run-signal-existence-audit.mjs / replay.mjs), so
datasets under ~880 rows risk zero folds.

Proposed iterations (ranked by feasibility)
------------------------------------------
1. K-fold stability test on existing BTC-USD 1h dataset (HIGH feasibility)
   - Apply k-fold (e.g., 5-fold) within the 2326-bar BTC-USD 1h series.
   - Tests whether the null result is stable across fold splits rather than an
     artifact of a single 4-fold walk-forward layout.
   - Feasible: existing dataset exceeds minimum; code in scripts/ (audit framework
     already uses generateWalkForwardSplits) supports varying fold counts.
   - Expected outcome: reinforces null if all folds show no significant signals.

2. Bootstrap / permutation control augmentation (MEDIUM feasibility)
   - Add bootstrap robustness (scripts/alpha_validation.py: bootstrap_robustness)
     and permutation controls to the audit family, comparing observed sign-test
     statistics against permuted-label null distributions.
   - Feasible: bootstrap module exists; can apply to existing BTC-USD 1h returns.
   - Note: improves control robustness but does not change economics direction
     (already null at realistic 0.60% taker fees).

3. Extended lookback and granularity sensitivity (LOW–MEDIUM feasibility)
   - Test 48-bar and 96-bar lookback (current default 24) on BTC-USD 1h.
   - Test coarser granularities where clean rows exist: BTC-USD 21600 (350 rows,
     may yield 0 folds), BTC-USD 86400 (432 rows, likely 1 fold at best),
     ETH-USD 21600 (350 rows). 300s granularities are missing for BTC-USD.
   - More granular (300s) not available; coarser granularities have insufficient
     observations for meaningful replication (under ~880 rows for default splits).
   - Expected outcome: null likely preserved; economics unchanged.

Impossible / infeasible iterations
----------------------------------
- 300s (5-min) granularities for BTC-USD audit replication: file missing in
  feed_cache (only 3600, 21600, 86400 exist for BTC-USD).
- News sentiment extension: 33 rows, needs 200+; impossible with current data.
- Onchain extension: <60 observations; impossible for replication.
- Prediction markets extension: ~6 groups; impossible for replication.
- Cross-validation across all 51 symbols at non-3600 granularities: only BTC, ETH,
  SOL, ZEC, OXT have any extra granularities; others have 3600 only.
- Cost-model sweep (lower/higher fees): audit already null at 0.60% taker + spread;
  changing fees will not reverse direction, only shift economics magnitude.

Top 3 ranked by feasibility
--------------------------
1. HIGH — K-fold stability on existing BTC-USD 1h (2326 rows, no new data needed).
2. MEDIUM — Bootstrap/permutation control augmentation (uses existing Python
   bootstrap framework, improves statistical rigor without changing dataset).
3. LOW–MEDIUM — Extended lookback (48/96 bars) on BTC-USD 1h feasible; coarser
   granularities (21600/86400) have too few rows (350/432) for standard fold
   replication (likely 0–1 folds), making replication inconclusive. 300s missing.

Files
-----
Proposal: scripts/scientific_iteration_proposals.md (this file)
Audit framework: scripts/run-signal-existence-audit.mjs
Replay / fold generation: scripts/run-decision-classifier-replay.mjs
Bootstrap / validation: scripts/alpha_validation.py
Data: data/feed_cache/coinbase_candles/
