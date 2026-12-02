# Prediction Market Cleaning / Audit-Readiness Design

## Source
- `data/feed_cache/prediction_markets/crypto.jsonl` (147 rows)
- `data/feed_cache/prediction_markets/search_all.jsonl` (245 rows)

## Schema (15 fields preserved)
platform | market_id | question | outcomes | outcome_prices | volume | end_date | is_open | yes_bid | yes_ask | spread | liquidity_score | category | keywords | raw_data | _cached_at

## Filter Rules (Synthetic Detection)
1. Group by `(market_id, platform)`.
2. Sort by `_cached_at` ascending.
3. Sliding 60-min window: compare `(outcome_prices, yes_bid, volume, spread)` to most recent retained row for same market.
4. If identical within window → synthetic duplicate; drop (retain first only).
5. Aggregate option: for exact duplicates, compute mean `volume`, min `spread`, max `liquidity_score`; retain one aggregated row with earliest timestamp.

## Predictive Variables (Clean Data)
Mapped to hourly buckets aligned with `data/btc_real_hourly.csv`:
- `implied_prob_delta`: `YES` price change from previous retained observation for same market.
- `volume_delta`: `volume` change from previous retained observation.
- `spread_change`: `spread` change from previous retained observation.
- `liquidity_score`: retained as-is; mapped to hourly bucket by averaging.

## Clean Observation Estimate
- Crypto: 3 unique market patterns (c1, k, p) × ~30-50 distinct observations after dedup → ~3 independent markets.
- Search_all: 3 unique market patterns (K1, k, p) × ~30-50 observations → ~3 independent markets.
- Combined clean: ~6 market groups, ~180-300 observations total, but **effective independent sample size = ~6 unique markets**, not 147 or 245.

## Fundamental Limitation
Only 3 independent market groups exist per file (crypto: c1, k, p; search_all: K1, k, p). All other rows are synthetic duplicates with fixed prices (YES 0.4 / NO 0.55 for k; YES 0.45/0.6 for others), fixed volume (99999 for k, 50000 for c1, 40000 for p), identical spread, identical timestamps cycling. Even after cleaning, the effective variation is from ~3 markets with ~30-50 time points. This does **NOT** support a statistical audit requiring >=200 independent observations with real price/volume variation.

## Augmentation Needed for Audit Feasibility
- Polymarket real-time feed (live token prices, not cached duplicates).
- Kalshi historical feed (historical event prices, not static synthetic).
- Additional crypto prediction markets: ETH, SOL, XRP, DOGE markets.
- Cross-market sentiment feeds (Twitter/X, news sentiment scores) to introduce independent variation.
- External BTC-USD candle feed (`data/btc_real_hourly.csv`) for hourly alignment but requires real market-level price movement, not duplicated fixed values.

## Audit Feasibility Verdict
**NOT FEASIBLE** with current data. Effective independent sample size (~6 markets, ~30-50 observations each) is far below the >=200 independent observations with variation threshold required for statistical audit. Augmentation with real-time feeds and additional market groups is mandatory.
