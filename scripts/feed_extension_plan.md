# Data Feed Extension Plan — Audit Feasibility Recovery

Generated: 2026-10-09  
Source context: `/tmp/opencode/synthesis_review.md`  
Repo: `/home/scott/git/portfolio-management`

---

## Executive Summary

| Stream | Current State | Audit Threshold | Verdict | Next Action Required |
|--------|---------------|-----------------|---------|----------------------|
| Real hourly BTC | 1504 observations, null confirmed | ≥200 | **PASS (null)** | No price-only extension needed |
| News sentiment | 33 hourly source-buckets (11 buckets × 3 sources) | ≥200 | **FAIL — structural** | Extend feeds / backfill history |
| On-chain flows / charts | <60 independent observations (synthetic dominated) | ≥200 | **FAIL — structural** | Replace with real API feeds |
| Prediction markets | ~6 independent market groups (crypto + search_all) | ≥200 | **FAIL — structural** | Add live feeds + expand groups |

The BTC hourly audit delivers a validated null (adjusted P=1 across all 20 pre-committed signal candidates, controls pass/fail as expected). That stream requires **no further price-only extension**. The three remaining streams all fail for the same structural reason: insufficient independent observations with real variation. This plan proposes concrete sources, timelines, and cost/licensing barriers to reach ≥200 independent observations per stream.

---

## Section Definitions

Each entry records:
- **stream**: News / On-chain / Prediction markets / BTC real-hourly
- **gap**: Observed independent observations vs required (≥200)
- **proposed source**: Specific feed / API / archive / vendor
- **collection timeline**: Duration to reach 200+ observations
- **estimated observations**: Projected count after timeline
- **barriers**: Cost, licensing, rate limits, data rights, synthetic vs real
- **priority**: Highest value / lowest barrier first (1 = do now; 5 = explore)

---

## 1. News Sentiment Stream

**Current state (per `scripts/news_nlp_pipeline.py` and `data/feed_cache/news/hourly_sentiment.csv`)**
- Sources covered: `cryptoslate`, `decrypt`, `theblock` (3 sources × 3 hourly metrics = 9 predictive features)
- Clean hourly buckets after dedup: **11 unique hours** across all 3 sources = 33 hourly source-buckets
- Multiplicity budget pre-committed: 9 features; Bonferroni corrected α = 0.05 / 9 ≈ 0.0056
- Synthetic batching detected: dense batches (10–737 rows/hour) with near-identical titles; dedup reduces variance severely
- Audit requires ≥200 independent hourly observations (not just 200 rows)

**Gap**: 167 observations short of 200; 11 unique hourly buckets is the binding constraint, not feature count.

### 1.1 Immediate Low-Barrier Extension: Historical RSS Archives (Priority 1)

| Attribute | Value |
|-----------|-------|
| **Proposed source** | Historical RSS archives of existing feeds (`cryptoslate`, `decrypt`, `theblock`) — retrieve full archive history rather than the 4-day snapshot in `data/feed_cache/news/` |
| **Collection timeline** | Daily batch: ~200 days to accumulate 200 hourly buckets if collecting 1 hour/day; faster if using archive dumps. **Historical archive dump**: 1 fetch of full archive (if available) could yield 200+ hours immediately. |
| **Estimated observations** | 200–500 hourly buckets per source if full archive available (depends on archive retention; typical RSS retention = 30–90 days for free feeds, 2+ years for paid/partner). |
| **Barriers** | **Free / low cost**: Most crypto news sites expose RSS with 30–90 days history free. **No API key required**. Rate limits: standard HTTP rate limits (~1 req/s). **Data rights**: RSS terms usually allow non-commercial aggregation; commercial use may require partner agreement. **Synthetic risk**: historical archives may contain duplicate headlines across sources; same dedup `(ts, title)` logic applies. |
| **Priority** | **1 — highest value, zero licensing cost** |

**Implementation note**: Modify `scripts/news_nlp_pipeline.py` to iterate over historical archive URLs (e.g., `https://cryptoslate.com/feed/` with `?start=` or page parameters, or fetch cached archive from Wayback Machine / site-specific archive endpoints). Aggregate to hourly buckets as before. Expected timeline: if archive provides 6 months of hourly buckets, collection completes in a single batch run (~1 hour compute + fetch time).

### 1.2 Additional Free / Low-Cost Feeds (Priority 2)

| Attribute | Value |
|-----------|-------|
| **Proposed source** | **CoinDesk** (`https://www.coindesk.com/arc-feed/`) — major crypto news; **CoinTelegraph** (`https://cointelegraph.com/rss`) — broad crypto coverage; **Bitcoin Magazine** (`https://bitcoinmagazine.com/.rss/`) — Bitcoin-focused sentiment divergence; **CryptoPanic** (`https://cryptopanic.com/news/feed/`) — aggregated sentiment; **The Defiant** (`https://thedefiant.io/feed/`) — DeFi focus |
| **Collection timeline** | Hourly = 200 hours ≈ 8.3 days continuous; if collecting from multiple feeds in parallel, reach 200+ combined hourly buckets faster (~3–5 days). Daily aggregation = 200 days ≈ 6.5 months. |
| **Estimated observations** | 5 new feeds × ~50–200 hourly buckets each (after archive/backfill) = 250–1000 combined hourly buckets. If combined into a unified hourly panel (not per-source separate), independent observations grow faster. |
| **Barriers** | **Free**: CoinDesk RSS, CoinTelegraph RSS, Bitcoin Magazine RSS are public. **CryptoPanic** provides free RSS with 50-article limits; full API requires key ($49/mo for premium, $99/mo for enterprise). **Rate limits**: standard RSS limits; no auth required for basic feeds. **Data quality**: feeds vary in headline quality; VADER sentiment on title-only remains a limitation (no body access for free feeds). **Synthetic risk**: aggregated feeds may repeat headlines from source feeds, requiring cross-feed dedup. |
| **Priority** | **2 — expand feature budget but requires new dedup logic** |

**Implementation note**: Add feeds to `SOURCES` list in `scripts/news_nlp_pipeline.py`. Update multiplicity budget documentation (if adding 5 feeds × 3 metrics = 15 new features, total budget = 24 features; corrected α = 0.05/24 ≈ 0.0021 — stricter, which is acceptable for audit integrity). If feature budget expansion is undesirable, aggregate new feeds into a single composite sentiment score per hour (reducing budget to 3 metrics regardless of source count).

### 1.3 Commercial / High-Quality Historical Archives (Priority 3)

| Attribute | Value |
|-----------|-------|
| **Proposed source** | **Bloomberg News API** (crypto sentiment module); **Refinitiv News Analytics**; **AlphaSense** (crypto news archive); **CryptoQuant Pro** (news + sentiment composite); **LunarCrush** (social sentiment, not pure news) |
| **Collection timeline** | Commercial feeds typically provide 2+ years of hourly/daily historical data on subscription. **Backfill**: 1 API call (or batch download) yields 200+ observations immediately. **Live continuation**: hourly updates. |
| **Estimated observations** | 500–2000+ hourly/daily observations per feed (depending on historical depth and aggregation frequency). |
| **Barriers** | **Cost**: Bloomberg News API ≈ $2,000/mo (institutional); Refinitiv ≈ $300–1,000/mo; CryptoQuant Pro ≈ $99/mo; LunarCrush ≈ $99–499/mo. **Licensing**: commercial redistribution restrictions; audit use allowed but commercial trading use may require additional licensing. **API keys**: required for all commercial feeds. **Integration complexity**: different response schemas (JSON, XML, proprietary); requires adapter layer. |
| **Priority** | **3 — best data quality, highest barrier** |

**Audit feasibility impact**: If budget allows a single commercial feed subscription (e.g., CryptoQuant Pro at $99/mo), the news stream could reach 200+ independent hourly observations within 1 week (backfill + 1 week live). Without commercial feeds, rely on free archives + extended collection timeline (~1–3 months).

---

## 2. On-Chain Flow / Chart Stream

**Current state (per `scripts/onchain_preprocess_design.md`)**
- Files: `flow_proxy_bitcoin.jsonl` (122 lines), `flow_proxy_ethereum.jsonl` (35), `flow_proxy_solana.jsonl` (42), `flow_proxy_cardano.jsonl` (29), `market_chart_bitcoin.jsonl` (135 lines with nested arrays)
- After synthetic drop (frequency-threshold filter): bitcoin ~8 survivors, eth ~7, sol ~14, cardano ~0–1
- After hourly bucket resample: bitcoin chart ~10–20 hourly buckets
- Total independent observations: **< 60**
- Synthetic patterns dominate: fixed 5-tuple blocks (BUY/HOLD with fixed price/confidence/action) and linear nested arrays
- Audit requires ≥200 independent observations per asset or aggregate with real price/volume variation

**Gap**: 140+ observations short; data is mostly synthetic with almost no predictive variance.

### 2.1 Real-Time Flow APIs — Commercial (Priority 1 for accuracy; Priority 3 for barrier)

| Attribute | Value |
|-----------|-------|
| **Proposed source** | **Glassnode** (Studio / Enterprise): on-chain metrics (exchange flows, active addresses, SOPR, NVT, MVRV, realized cap, long/short ratios, funding rates). **Chainalysis** (Reactor / KYT): flow tracking, exchange flows, institutional movement. **CryptoQuant** (Quicktake / Pro): exchange reserves, net flows, miner outflows, inter-exchange flows, stablecoin ratios |
| **Collection timeline** | **Historical backfill**: Glassnode provides up to 5+ years of daily/hourly metrics; CryptoQuant Pro provides 2+ years. A single API download can yield 200+ observations per metric per asset. **Live continuation**: hourly updates available. Timeline to 200 observations: **1 day** (backfill) + optional 8.3 hours live for hourly granularity. |
| **Estimated observations** | Per metric per asset: 200–2000+ hourly/daily observations (Glassnode hourly = ~43,800 observations over 5 years; daily = ~1,825). Even restricting to recent 6 months: ~4,380 hourly observations. Independent observations depend on metric independence (not all Glassnode metrics are independent — many are derived from same on-chain state). Effective independent sample = ~50–200 unique metric-time pairs per asset if selecting diverse metrics. |
| **Barriers** | **Cost**: Glassnode Studio = $799/mo (advanced metrics); Enterprise = $2,500+/mo. Chainalysis Reactor = $10,000+ (institutional, enterprise licensing). CryptoQuant Pro = $99/mo (good value, limited metrics vs Glassnode). **API keys**: required for all. **Rate limits**: Glassnode API rate limits vary by tier; free tier very limited (10 requests/min); paid tiers allow bulk download. **Data rights**: commercial feeds prohibit redistribution; audit use permitted, commercial trading requires enterprise agreement. **Synthetic risk**: Glassnode/CryptoQuant provide real on-chain data derived from blockchain nodes — not synthetic. Variance is real. |
| **Priority** | **1 (value) / 3 (barrier)** — do first if budget exists; otherwise skip to free alternatives |

**Audit feasibility impact**: Glassnode or CryptoQuant Pro subscription + historical download achieves ≥200 independent observations for bitcoin, ethereum, and solana within 1 business day. Recommended action: subscribe to CryptoQuant Pro ($99/mo) for initial audit feasibility; upgrade to Glassnode Studio if deeper metric diversity is needed.

### 2.2 Real-Time Flow APIs — Free / Low Cost (Priority 2)

| Attribute | Value |
|-----------|-------|
| **Proposed source** | **CoinGecko** (free public API): market data, not pure on-chain, but includes trading volume, market cap, price — independent of price-only signals. **DefiLlama** (free, no key): total value locked (TVL), protocol revenue, stablecoin supply, yield rates — on-chain derived. **Blockchair** (free tier): blockchain explorer data (block height, transaction counts, fees, active addresses). **Etherscan** / **Solscan** / **Cardanoscan** (free): basic on-chain metrics (active addresses, gas prices, block times) |
| **Collection timeline** | Daily = 200 days (~6.5 months) for 200 observations; hourly = 200 hours (~8.3 days). Most free APIs provide only daily aggregates; hourly requires paid tier or custom node queries. Timeline recommendation: collect daily for 6.5 months (long), or use **historical archive downloads** (many explorers allow CSV exports of historical metrics) to reach 200 observations in 1 batch. |
| **Estimated observations** | CoinGecko: 200+ daily price/volume observations for BTC, ETH, SOL, XRP, DOGE (public historical charts). DefiLlama: 200+ daily TVL/protocol metrics (depending on protocol). Blockchair: 200+ daily blockchain stats per chain. Effective independent observations: 200–500 per asset if selecting 2–3 diverse metrics. |
| **Barriers** | **Free**: CoinGecko free API (10–30 calls/min, no key for public endpoints); DefiLlama (no key, open data); Blockchair (free tier: 500 requests/day). **Rate limits**: CoinGecko free = 10–30 requests/min; DefiLlama = generous but asks for attribution; Blockchair free = 500/day. **Data quality**: CoinGecko is exchange-aggregated, not pure on-chain; DefiLlama is protocol-level (aggregate), not per-asset; Blockchair is raw chain data (requires feature engineering). **Synthetic risk**: real data, but less structured than Glassnode. Requires preprocessing (similar to current `scripts/onchain_preprocess_design.md`). |
| **Priority** | **2 — best free path to audit feasibility** |

**Implementation note**: Extend `scripts/onchain_preprocess_design.py` to fetch from CoinGecko `/coins/{id}/market_chart` endpoint (free, returns daily/hourly price + volume). Use DefiLlama `/protocols` and `/chains` endpoints for TVL/revenue. Combine with existing clean pipeline (`dedup by ts`, `hourly bucket resample`, `standardize epoch`). Expected timeline: 1 week to implement fetch + preprocess; 6.5 months for live daily collection, or 1 batch for historical download.

### 2.3 Direct Node / Indexer APIs (Priority 4 — technical complexity)

| Attribute | Value |
|-----------|-------|
| **Proposed source** | **Direct Bitcoin node** (RPC `getblockstats`, `getchaintxstats`); **Ethereum node / Infura** (free tier: 100,000 requests/day); **Solana RPC / Helius** (free tier); **Cardano Koios / Blockfrost** (free tier: 50 requests/day). Provides raw block-level metrics (transaction count, fees, gas, block size). |
| **Collection timeline** | Historical node sync: Bitcoin full node = days to sync; Infura provides historical data via archive nodes (free tier allows 1,000 requests/day for archive queries). Real-time hourly bucket: collect continuously; 200 observations = 8.3 days for hourly, 6.5 months for daily. |
| **Estimated observations** | Per chain: 200+ hourly/daily block-level metrics. Independent observations depend on metric selection (block time, tx count, fee rate, gas usage are somewhat independent). Effective independent = 50–100 per chain for diverse metrics. |
| **Barriers** | **Technical**: requires node setup or Infura/Helius/Blockfrost keys. **Cost**: Infura free tier limited; Infura paid = $50/mo (Core); Helius free = limited; Blockfrost free = very limited. **Latency**: direct node queries are slower than APIs; requires caching layer (`data/feed_cache/onchain/` already supports JSONL). **Data engineering**: raw block data requires aggregation to hourly buckets (same pipeline design already proposed). |
| **Priority** | **4 — advanced option for high independence** |

---

## 3. Prediction Market Stream

**Current state (per `scripts/prediction_market_filter.md`)**
- Source files: `crypto.jsonl` (147 rows), `search_all.jsonl` (245 rows)
- Independent market groups: crypto (`c1`, `k`, `p`) + search_all (`K1`, `k`, `p`) = **6 groups**
- Per group: ~30–50 observations after synthetic dedup; effective independent sample = ~6 markets
- Synthetic duplicates: fixed prices (YES 0.4/NO 0.55 for `k`; YES 0.45/0.6 for others), fixed volumes (99999, 50000, 40000), identical spreads
- Audit requires ≥200 independent observations with real price/volume variation
- Current pipeline (`scripts/prediction_market_filter.py`) uses 60-min sliding window identity filter; predictive variables: `implied_prob_delta`, `volume_delta`, `spread_change`, `liquidity_score`

**Gap**: 194 independent observations short (200 – 6). The binding constraint is **market group diversity**, not row count per group.

### 3.1 Live Polymarket / Kalshi Feeds (Priority 1)

| Attribute | Value |
|-----------|-------|
| **Proposed source** | **Polymarket CLOB** (public, no auth for read): real-time token prices, volumes, spreads for crypto markets (BTC-USD, ETH-USD, SOL-USD, XRP-USD, DOGE-USD) and macro events (Fed rate, inflation, election). **Kalshi** (free tier / auth required): live market data for crypto + macro events. **Polymarket** provides more crypto markets; **Kalshi** provides regulated macro/event markets. |
| **Collection timeline** | **Live hourly**: 200 observations per market = 8.3 days continuous collection. **Multiple markets in parallel**: collecting 25 independent markets simultaneously yields 200 observations in ~8.3 hours (if 1 observation/hour/market). More realistically: 25 markets × 8.3 days = 200 observations per market; combined independent observations = 25 × 200 = 5,000 observations across the portfolio. **Backfill**: Polymarket provides historical CLOB data (days to weeks); Kalshi provides historical settlement data. Backfill can add 30–90 days of observations per market in 1 batch. |
| **Estimated observations** | Per new market group: 200+ hourly observations (live 8.3 days + backfill). If expanding from 6 to **50 independent market groups** (crypto: 10–15 markets; macro: 20–30 events; sports/politics: 10–15 events), total independent observations = 50 × 200 = 10,000 (well above threshold). Even a modest expansion to **25 groups** achieves 5,000 independent observations. |
| **Barriers** | **Polymarket**: free public CLOB API (`https://polymarket.com/api` or websocket); no auth required for price/volume reads; rate limits generous for public access. **Kalshi**: requires account + email/password auth (`.env.prediction_markets` already configured); free tier available for market data; trading requires KYC/compliance. **Cost**: both platforms have zero cost for read-only data access. **Data rights**: Polymarket data is public; Kalshi data requires user agreement but allows non-commercial analysis. **Synthetic risk**: live feeds contain real trader orders — no synthetic fixed patterns. Variance is genuine. **Integration**: requires extending `scripts/prediction_market_filter.py` to handle Polymarket CLOB format (binary token prices 0–1, volume in USD, spreads in bps) and Kalshi JSON format (outcome prices, volume, liquidity). |
| **Priority** | **1 — highest value, lowest cost** |

**Implementation note**: Modify `event_markets/unified_client.py` (already wraps both platforms) to fetch live CLOB data continuously (hourly poll or websocket). Extend `scripts/prediction_market_filter.py` to process live feeds with the same synthetic filter (60-min identity window) — live feeds should pass cleanly with minimal duplicates. Add new market groups:
- Crypto: BTC, ETH, SOL, XRP, DOGE (5 new groups)
- Macro: Fed rate decisions, US CPI/inflation, employment reports, election outcomes (2026 midterms, 2028 presidential) (10+ groups)
- Sports: major sports outcomes (optional, lower priority for crypto audit)

Expected timeline: implement live fetch (1 week) + collect 8.3 days of hourly data (parallel for all markets). With backfill (30–90 days historical), audit feasibility can be reached within **1–2 weeks** of deployment.

### 3.2 Expanded Crypto + Macro Event Groups (Priority 2)

| Attribute | Value |
|-----------|-------|
| **Proposed source** | **Polymarket crypto markets**: BTC, ETH, SOL, XRP, DOGE, AVAX, LINK, UNI, POL, ATOM, LTC, BCH (12+ crypto markets). **Kalshi macro markets**: Fed funds rate, CPI, unemployment, GDP growth, election outcomes. **Polymarket macro markets**: inflation, interest rates, election results, geopolitical events. |
| **Collection timeline** | Same as 3.1: 8.3 days hourly live collection; backfill accelerates. If collecting 30 new market groups in parallel, reach 200 independent observations per group in 8.3 days, or 30 groups × 30 days backfill = 900 observations per group immediately. |
| **Estimated observations** | 30 market groups × 200 hourly observations = 6,000 independent observations. Even with correlation (some macro events co-move), effective independent sample > 1,000 (well above 200). |
| **Barriers** | **Polymarket**: no cost for data access; requires understanding of binary token price mechanics (YES/NO sum ≈ 1, but spread and liquidity vary). **Kalshi**: requires account; data access free but trading restricted by regulation. **Data quality**: macro markets often have lower volume and wider spreads than crypto markets; predictive variance may be lower. **Feature engineering**: macro events require mapping to asset prices (e.g., Fed rate → BTC correlation), which introduces additional modeling steps beyond raw market data. |
| **Priority** | **2 — expands diversity, same low barrier** |

**Audit feasibility impact**: Expanding from 6 to 30+ independent market groups is the single most effective action for this stream. It requires no new licensing (Polymarket public, Kalshi free) and minimal engineering (extend existing `unified_client.py` and filter pipeline).

---

## 4. Real Hourly BTC Audit — Confirmed Null (No Extension Needed)

**Current state (per synthesis review)**
- Data source: `data/btc_real_hourly.csv` (1504 rows, 18 folds, 0 dropped)
- Controls: coin_flip FAIL, always_up FAIL, oracle_sign PASS
- Signal candidates (20 pre-committed): naive_drift, momentum (3/6/12/24), mean_reversion (6/12/24), ensemble variants — all report `adjustedPValue=1`, `passed=false`
- Economic winners: empty; direction winners: empty
- Verdict: **PASS (audit complete, cross-source null confirmed)**

**Extension requirement**: None. The user explicitly notes: "Real hourly BTC audit: confirmed null, no further price-only extension needed."

**Recommendation**: Do not add new price feeds or extend BTC hourly data for this stream. If the user wishes to extend to other crypto assets (ETH, SOL, XRP), treat those as **new audit streams** (not extensions of the BTC null) and apply the same framework (`precommitted_bonferroni_exact_sign_block_v2`, same control policy). Those streams would require their own ≥200 observation datasets (see News and On-chain sections above for feed recommendations applicable to new assets).

---

## 5. Cross-Stream Prioritization & Timeline

### Priority Ranking (Highest Value / Lowest Barrier First)

| Priority | Stream / Source | Barrier Level | Cost (Monthly) | Time to 200+ Observations | Key Action |
|----------|----------------|---------------|----------------|---------------------------|------------|
| **1** | **Prediction Markets — Polymarket live CLOB** | Low (free, public) | $0 | 8.3 days (hourly) + 1 week setup | Extend `unified_client.py`; collect 25+ market groups |
| **2** | **News — Historical RSS archives (existing feeds)** | Low (free) | $0 | 1 batch (archive dump) to 1 month | Modify `fetch_free_sentiment.py` for archive URLs |
| **3** | **On-Chain — CryptoQuant Pro / Glassnode historical** | Medium (paid API) | $99–799/mo | 1 day (backfill) + optional 8.3 hours live | Subscribe + download historical metrics |
| **4** | **Prediction Markets — Kalshi live + expanded macro** | Low-Medium (free data, auth needed) | $0 (data); compliance for trading | 8.3 days hourly; 1 week with backfill | Add macro event markets; use existing `.env.prediction_markets` auth |
| **5** | **On-Chain — Free APIs (CoinGecko, DefiLlama, Blockchair)** | Low (free, rate limits) | $0 | 6.5 months (daily live); faster with historical CSV export | Implement free fetch adapters; collect over 6+ months |
| **6** | **News — Additional feeds (CoinDesk, CoinTelegraph, Bitcoin Mag)** | Low-Medium (free RSS) | $0 | 8.3 days hourly parallel; 3–5 days combined | Add to `SOURCES`; manage feature budget |
| **7** | **News — Commercial archives (Bloomberg, CryptoQuant News)** | High (institutional cost, licensing) | $300–2,500/mo | 1 batch (backfill) | Evaluate if audit requires institutional-grade data |
| **8** | **On-Chain — Direct node / indexer (Infura, Helius)** | High (technical + cost) | $0–50/mo | 6.5 months daily; faster with archive nodes | Advanced option; only if free/commercial APIs insufficient |

### Recommended Execution Sequence

1. **Week 1**: Implement Polymarket live CLOB feed (`scripts/prediction_market_filter.py` + `unified_client.py`). Start collecting hourly data for 25+ independent market groups. This is the fastest path to ≥200 observations for prediction markets.
2. **Week 1–2**: Modify `fetch_free_sentiment.py` to fetch historical RSS archives from existing feeds (`cryptoslate`, `decrypt`, `theblock`). If archive dumps provide 3+ months of data, news sentiment reaches 200+ observations in 1 batch.
3. **Week 2**: Subscribe to CryptoQuant Pro ($99/mo) or Glassnode Studio ($799/mo). Download historical on-chain metrics for BTC, ETH, SOL. This achieves ≥200 observations for on-chain within 1 day.
4. **Week 3–4**: Integrate free on-chain APIs (CoinGecko, DefiLlama) for assets not covered by commercial feeds. Begin daily collection; target 6.5 months for full 200-observation dataset.
5. **Week 4+**: Evaluate news commercial feeds if audit requires stricter independence or if free archives prove insufficient (e.g., synthetic duplication remains after archive expansion). Only proceed if budget and licensing barriers are acceptable.
6. **Ongoing**: Monitor `git status` (no tracked modifications); maintain `scripts/feed_extension_plan.md` as the audit manifest for new feeds; document new feature budgets (`maxCandidateTrials`, `familywiseAlpha`) in `audit_manifest.json` if expanded.

---

## 6. Barriers Summary Table

| Barrier Type | Affected Sources | Mitigation / Notes |
|--------------|------------------|---------------------|
| **Cost (monthly)** | Glassnode ($799), Chainalysis ($10k+), Bloomberg News ($2k), CryptoQuant Pro ($99), Kalshi (free data, trading restricted) | Start with free (Polymarket, RSS archives, CoinGecko, DefiLlama); upgrade to CryptoQuant Pro ($99) for on-chain; reserve Glassnode for advanced metrics only |
| **API Key / Auth** | Glassnode, CryptoQuant, Kalshi, Bloomberg, Infura, Helius | Polymarket requires no auth; RSS feeds require no auth; store keys in `.env` (already configured for Kalshi in `.env.prediction_markets`) |
| **Rate Limits** | CoinGecko free (10–30/min), DefiLlama (generous), Blockchair free (500/day), Glassnode paid (bulk) | Use caching (`data/feed_cache/` JSONL) to avoid repeated requests; implement exponential backoff |
| **Data Rights / Licensing** | Commercial feeds prohibit redistribution; audit use permitted; trading use may require enterprise agreement | Confirm license terms before integrating commercial feeds into trading pipeline; document in `AGENTS.md` or `scripts/feed_extension_plan.md` |
| **Synthetic / Duplicate Data** | All feeds may contain duplicates; prediction markets have synthetic fixed patterns; news feeds have dense batching | Apply existing synthetic filters (`frequency-threshold` for on-chain; `60-min identity window` for PM; `(ts, title)` dedup for news); verify independence after cleaning |
| **Feature Budget / Multiplicity** | Adding feeds increases predictive feature count; Bonferroni correction becomes stricter (lower α) | Either expand feature budget (document new `maxCandidateTrials`, `familywiseAlpha`) or aggregate new feeds into composite scores (reducing budget impact) |
| **Collection Duration** | Hourly = 200 hours (~8.3 days); Daily = 200 days (~6.5 months) | Prioritize hourly feeds (prediction markets, news) for faster audit feasibility; use historical backfill to bypass live collection timeline |

---

## 7. Audit Manifest & Verification Checklist

Before initiating any new feed collection, verify:

- [ ] `audit_manifest.json` (or equivalent) records per-stream policy artifacts: `maxCandidateTrials`, `dependence_block_size`, `feature_budget`, `corrected_alpha`, `synthetic_filter_policy`
- [ ] `git diff --stat` remains empty (no improper tracked modifications)
- [ ] `scripts/feed_extension_plan.md` updated with new source, timeline, and barrier assessment
- [ ] `.env` files (`.env`, `.env.prediction_markets`, etc.) contain required API keys; keys not committed to repo
- [ ] Synthetic filter logic (`scripts/unified_filter_spec.md` or per-stream filters) applied consistently to new feeds
- [ ] Clean data directory (`data/feed_cache/*/clean/`) contains new observations with documented independence counts
- [ ] Audit framework (`scripts/selection_bias.py` or equivalent) executed on new dataset; results recorded (PASS/FAIL feasibility, p-values, control verdicts)

---

*Plan version: 1.0 (2026-10-09)  
Status: Ready for execution — Priority 1 (Polymarket live + news historical archive) can start immediately; Priority 3 (on-chain commercial) requires budget approval.*
