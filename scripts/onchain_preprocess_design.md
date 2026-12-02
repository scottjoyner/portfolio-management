ON-CHAIN DATA PREPROCESSING DESIGN
=====================================
Source directory: data/feed_cache/onchain/
Files: flow_proxy_*.jsonl (bitcoin 122, eth 35, sol 42, card 29 lines) and market_chart_*.jsonl (bitcoin 135, ripple, solana lines).

PIPELINE STEPS (proposed)
-------------------------
1. DEDUP BY ts
   - For flow_proxy files: group by ts, keep first occurrence, discard exact duplicates. Resulting unique ts counts: btc 36, eth 35, sol 42, card 29.
   - For market_chart files: group by ts; nested arrays (prices, market_caps, total_volumes) contain 73 points each but are nearly identical across lines (only last point shifts). Dedup to unique ts (bitcoin: 58).

2. FILTER SYNTHETIC FIXED-BLOCK ROWS
   - Flow files contain synthetic fixed-value blocks (e.g., bitcoin: 87 copies of price=102.0/confidence=0.36/action=BUY and 29 copies of price=100.5/confidence=0.0/action=HOLD). After removing duplicates, detect rows that match the synthetic pattern exactly (same 5-tuple) and drop them. Only the non-synthetic outliers remain.
   - Estimated survivors: bitcoin ~8, eth ~7, sol ~14, card ~1 (card has only 1 unique tuple, all synthetic; likely 0 independent observations after filtering). 

3. RESAMPLE NESTED ARRAYS TO HOURLY BUCKETS
   - Chart nested arrays use millisecond timestamps ([ms_int, float]). Convert ms to datetime, bucket to hourly mean/median for prices, market_caps, total_volumes. Standardize epoch: convert all to UTC seconds (or ms) consistently.
   - After dedup + hourly bucket: bitcoin chart ~58 unique ts -> if spread across time, maybe ~10-20 hourly buckets (arrays overlap heavily). Ripple/solana charts need same treatment.

4. STANDARDIZE EPOCH UNITS
   - Flow proxy uses sec epoch; chart uses ms epoch. Convert all to UTC datetime or to a single integer scale (e.g., seconds since epoch) before merging.

ESTIMATED CLEAN INDEPENDENT OBSERVATIONS
------------------------------------------
- flow_proxy_bitcoin: ~8 (after synthetic drop)
- flow_proxy_ethereum: ~7
- flow_proxy_solana: ~14
- flow_proxy_cardano: ~0-1 (all synthetic fixed block)
- market_chart_bitcoin: ~10-20 hourly buckets (after dedup and hourly aggregation of nested arrays)
- market_chart_ripple / solana: need inspection; likely similar small counts.

Total across all files: < 60 independent observations, far below audit threshold.

PREDICTIVE VARIABLES RETAINED
----------------------------
- flow_proxy variables that survive: volume_anomaly, price_trend, confidence, action (only for non-synthetic outliers; mostly HOLD with low confidence and small trends). Synthetic BUY/SELL blocks with fixed confidence/action offer no variance and are removed.
- market_chart variables: prices, market_caps, total_volumes (survive dedup/hourly bucket but with reduced variance due to synthetic linear arrays).
- Note: predictive variance is severely depleted; only outlier rows contain meaningful variation.

AUDIT FEASIBILITY
-----------------
The existing audit framework requires >= 200 independent observations. After cleaning, the dataset yields < 60 independent observations (likely < 30 after aggressive synthetic filtering). It is NOT sufficient.

AUGMENTATION / COLLECTION NEEDED
--------------------------------
- Replace synthetic feed generation with real on-chain API feeds (e.g., CoinGecko, DefiLlama, Chainalysis, or direct node data) for at least 200 independent hourly observations per asset.
- Add temporal depth: collect over multiple months, not just a single synthetic snapshot window.
- For chart data, collect actual market tick data rather than linear synthetic arrays.
- If augmentation is impossible, the audit framework cannot be applied; the dataset must be marked as synthetic/non-auditable.
