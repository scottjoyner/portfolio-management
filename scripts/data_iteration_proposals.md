# Data Iteration Proposal — Audit Extension Feasibility (2026-10-09)

Repo: `/home/scott/git/portfolio-management`  
Prepared for: audit sample-size recovery (>=200 independent observations per failing stream)

---

## 1. What is already configured (repo audit)

| Source / Script | Configured? | Status in this environment |
|-----------------|-------------|---------------------------|
| `scripts/fetch_free_sentiment.py` | Yes — `alternative.me` Fear & Greed (`limit=0` -> 3167 days from 2018-02-01). No API key. Daily composite (not hourly). | **Accessible** (tested 200 OK, data returns). Daily horizon only (`horizonMinutes=1440`). Not independent of price (momentum/volume are inputs). |
| `data/fetch_coinbase.log` | Yes — Coinbase Pro candles (`https://api.exchange.coinbase.com/products/{pair}/candles`). | **Broken/deprecated** in this environment: HTTP 400/404 on all pairs (BTC-USD, ETH-USD, SOL-USD, etc.). Endpoint returns `"list" object has no attribute 'get'` (schema mismatch). Not usable for backfill without repair or replacement. |
| `event_markets/unified_client.py` + `.env` | Yes — Kalshi (`email` + `password` + `api_key_id` + `private_key_path` + `base_url`) and Polymarket (`relayer_url`, `relayer_api_key`, `clob_host`). `.env.prediction_markets` also present? No separate file; auth lives in `.env`. | **Accessible** (tested `clob.polymarket.com` -> 200, ~1.8 MB payload; Kalshi auth variables set). Polymarket public CLOB requires no auth for price/volume reads. Kalshi requires account/auth for live market data. |
| `scripts/news_nlp_pipeline.py` | Yes — feeds `cryptoslate`, `decrypt`, `theblock`. Dedup by `(ts, title)`. VADER sentiment on title only. | **Data present** but structurally synthetic: dense batches (10-737 rows/hour) with near-identical titles; after dedup only **11 unique hourly buckets** per source = **33 clean hourly source-buckets** (9 predictive features). RSS archives available (free, 30-90 days retention typical). |
| `scripts/onchain_preprocess_design.py` | Yes — `bitcoin`, `ethereum`, `solana`, `cardano` flow proxies; `bitcoin` market chart. Synthetic filter (`frequency-threshold`, `hourly bucket resample`). | **Synthetic dominated**: after filter, bitcoin ~8 survivors, eth ~7, sol ~14, cardano ~0-1. Effective independent observations **< 60**. Real APIs needed. |
| `scripts/prediction_market_filter.py` | Yes — synthetic identity filter (60-min sliding window) on `crypto.jsonl` + `search_all.jsonl`. | **Synthetic/repeated**: only **6 independent market groups** (`c1`, `k`, `p` + `K1`, `k`, `p`). Fixed prices (YES 0.4/NO 0.55, 0.45/0.6), fixed volumes (99999, 50000, 40000). No real variance. |
| `.env` (repo root) | Yes — Kalshi email (`kipnerter@gmail.com`), password masked (`?` — **missing**), API key (`08cf9263...`), private key path (`/home/scott/Downloads/kalshi_api_key_20260701.txt` — **exists? unverified**), Polymarket relayer key (`019f487b...`), wallet private key (`0x079d...`), chain ID (`137`), CLOB host (`clob.polymarket.com`). Safety: `ARBITRAGE_LIVE_ENABLED=false`, `KILL_SWITCH=false`. | Auth variables set but **Kalshi password is missing** (`?`). Polymarket relayer key present but `POLYMARKET_RELAYER_CREDENTIALS_PATH=?idk`. No trading keys committed to repo. |
| `data/feed_cache/news/` | JSONL feeds for 3 sources. Real headlines but batched. | **Synthetic batching confirmed** (identical `ts` blocks with repeated titles). Requires archive expansion + cross-feed dedup for audit independence. |
| `data/historical/BTC-USD_daily.csv` | Exists (14K rows per prompt, but file shows 252 rows, all date `2023-05-11`). | **Broken/synthetic**: constant date; no predictive variance. Not usable for audit extension. |
| `data/feed_cache/coinbase_candles/` | Multiple parquet files (e.g., `DOGE-USD/3600.parquet`). | **Clean candles** (51 symbols, 3600s) — sufficient for price-only audit. Confirmed in prompt. |
| `data/btc_real_hourly.csv` | 1504 clean rows. | **Sufficient**; audit delivers validated null (`adjustedPValue=1`, controls pass/fail as expected). No extension needed per prompt. |

---

## 2. External API accessibility (tested from this host)

| Endpoint / API | Access? | Notes / Barriers |
|----------------|---------|-------------------|
| `api.alternative.me/fng` | OK 200, `limit=0` returns 3167 rows | Free, no auth. Daily only. |
| `clob.polymarket.com` (CLOB) | OK 200, ~1.8 MB payload | Free public read; no auth required for price/volume/order-book. Rate limits generous but undocumented. Real-time data available. |
| `api.coingecko.com/api/v3/ping` | OK 200 (`gecko_says`) | Free tier: 10-30 calls/min (public endpoints). No key required for basic market_chart/price. Historical CSV export available. Rate limits documented. |
| `api.llama.fi/protocols` | OK 200, 8675 protocols | Free, no auth, generous limits. Daily TVL/protocol revenue. Not pure per-asset on-chain. |
| `www.coindesk.com/arc-feed/` (RSS) | OK 200 (7659 bytes) | Free RSS. 30-90 days retention typical. No auth. Requires parsing (`feedparser` or `rxml`). |
| `cointelegraph.com/rss` | OK 200 | Free RSS. Same retention limits. |
| `bitcoinmagazine.com/.rss/` | FAIL 404 Not Found | URL may have changed; requires updated endpoint (e.g., `https://bitcoinmagazine.com/feed/`). Not a blocking barrier — alternative feeds cover gap. |
| `https://api.exchange.coinbase.com/products/{pair}/candles` | FAIL 400/404 (all pairs) | Endpoint broken or deprecated in this environment. `fetch_coinbase.log` confirms repeated failures (404 `Not Found` -> 400 `Bad Request` -> `"list" object has no attribute 'get'`). Not recoverable without SDK/update. |
| Kalshi `https://api.elections.kalshi.com/trade-api/v2` | Auth variables present but **password missing** (`?`) and `POLYMARKET_RELAYER_CREDENTIALS_PATH` set to `?idk`. | Read-only market access may work with API key auth (`api_key_id` + `private_key_path`) if file exists at `/home/scott/Downloads/kalshi_api_key_20260701.txt`. Trading/auth requires complete credentials. Not verified in this session. |

---

## 3. Three specific data extension paths

### Path A — Prediction Markets (Highest Priority)

**Why**: Only 6 independent market groups; synthetic duplicates dominate. Polymarket public CLOB is real-time, free, and requires zero licensing cost.

**Action**: Extend `event_markets/unified_client.py` to poll `clob.polymarket.com` continuously (hourly poll or websocket). Add 25+ new independent market groups (crypto: BTC, ETH, SOL, XRP, DOGE, AVAX, LINK, UNI, POL, ATOM, LTC, BCH; macro: Fed rate, CPI, inflation, employment, election outcomes; sports: optional). With 25 markets x hourly collection, 200 observations per group = **8.3 days** live. With 30-day historical backfill (Polymarket provides historical settlement/CLOB data), audit feasibility reached in **1-2 weeks**.

| Attribute | Value |
|-----------|-------|
| **Source** | Polymarket public CLOB (`https://clob.polymarket.com`) + Kalshi live (`api.elections.kalshi.com` — requires completing `.env` auth). |
| **Cost** | $0 (Polymarket read-only); $0 (Kalshi data access — trading restricted by regulation/KYC). |
| **Timeline to 200+ obs** | **8.3 days hourly live** (parallel for all markets). With 30-day backfill: **~3-5 days** (download + process). |
| **Feasibility** | **High** — APIs tested and accessible; existing pipeline (`unified_client.py`, `prediction_market_filter.py`) requires only new market-group mapping. Barrier: Kalshi auth incomplete (`.env` password missing). Polymarket requires no auth for reads. |
| **Barriers** | Polymarket: rate limits undocumented but generous; synthetic duplicates still possible in live feed (must apply existing 60-min identity filter). Kalshi: requires completed auth (`KALSHI_PASSWORD`, `POLYMARKET_RELAYER_CREDENTIALS_PATH`); trading requires KYC/compliance; audit-only use permitted. Feature budget: adding 25 groups x 4 variables = 100 new predictive features; either expand multiplicity budget (stricter Bonferroni) or aggregate to composite score (recommended). |
| **Implementation note** | Modify `scripts/prediction_market_filter.py` to handle live CLOB JSON (binary token prices 0-1, USD volume, bps spread). Extend `.env` with working Kalshi password and relayer path (verify `/home/scott/Downloads/kalshi_api_key_20260701.txt` exists). Monitor `git status` (no tracked modifications). |

---

### Path B — News Sentiment (Medium Priority, Zero Cost)

**Why**: Only 33 clean hourly source-buckets (3 feeds x 11 hours). Archive expansion is the fastest zero-cost recovery.

**Action**: Modify `scripts/fetch_free_sentiment.py` or `news_nlp_pipeline.py` to fetch historical RSS archives from existing feeds (`cryptoslate/feed/`, `decrypt/feed/`, `theblock/feed/`) plus additional free feeds: CoinDesk (`arc-feed/`), CoinTelegraph (`rss`), CryptoPanic (`news/feed/` — 50-article free limit). Aggregate hourly as before (`(ts, title)` dedup + VADER sentiment + hourly mean/max/delta). Expected archive depth: 30-90 days free retention -> 720-2160 hourly buckets per source. Even 3 sources x 60 days = 4320 hourly buckets -> well above 200 independent observations.

| Attribute | Value |
|-----------|-------|
| **Source** | Historical RSS archives: `cryptoslate.com/feed/`, `decrypt.co/feed/`, `theblock.co/feed/`, `coindesk.com/arc-feed/`, `cointelegraph.com/rss`, `cryptopanic.com/news/feed/`. |
| **Cost** | $0 (free RSS). CryptoPanic full API requires key ($49/mo premium) — skip for audit; free RSS sufficient. |
| **Timeline to 200+ obs** | **1 batch** (archive dump, ~1 hour compute + fetch) if archives provide 3+ months. Live hourly: 200 hours = **8.3 days** (parallel across feeds). Combined: **~1 week** with archive + live start. |
| **Feasibility** | **Medium-High** — feeds accessible; `feedparser` or `urllib` parsing required; same synthetic risk applies (duplicate headlines across sources). Dedup logic (`(ts, title)`) already implemented; must extend to cross-feed dedup. |
| **Barriers** | RSS retention: 30-90 days typical for free feeds. Data rights: RSS terms allow non-commercial aggregation; commercial trading may need partner agreement. Rate limits: ~1 req/s standard. Synthetic batching: dense batches remain in archives; same `frequency-threshold` filter must be applied. Feature budget: 5 new feeds x 3 metrics = 15 new features; total budget 24 (corrected alpha ~0.0021). Recommend aggregating new feeds into single composite sentiment score per hour to avoid stricter alpha. |

---

### Path C — On-Chain Flow / Chart (Medium Priority, Paid Option Recommended)

**Why**: Synthetic/repeated on-chain data (< 60 observations) requires real blockchain-derived metrics. Commercial APIs provide 200+ observations in 1 day via historical backfill.

**Action**: Subscribe to **CryptoQuant Pro ($99/mo)** or **Glassnode Studio ($799/mo)**. Download historical metrics for BTC, ETH, SOL (exchange flows, active addresses, SOPR, NVT, MVRV, realized cap, funding rates, stablecoin ratios). Even 6 months of hourly data = ~4,380 observations per metric. Free alternative: **CoinGecko** (`/coins/{id}/market_chart`) + **DefiLlama** (`/protocols`, `/chains`) — daily only, requires 6.5 months live collection (200 days) for 200 observations; faster with historical CSV exports from explorer sites (`Blockchair`, `Etherscan`).

| Attribute | Value |
|-----------|-------|
| **Source** | Commercial: CryptoQuant Pro ($99/mo) or Glassnode Studio ($799/mo). Free: CoinGecko (public API, 10-30/min, no key), DefiLlama (open data, no key), Blockchair (free: 500 req/day), Etherscan/Solscan/Cardanoscan (free). |
| **Cost** | CryptoQuant Pro: **$99/mo**; Glassnode Studio: **$799/mo**; Free alternatives: **$0** (slower). |
| **Timeline to 200+ obs** | **Commercial backfill: 1 day** (single API download) + optional 8.3 hours live for hourly granularity. **Free daily live: 6.5 months** (200 days). **Free historical CSV**: 1 batch (if explorer provides export). |
| **Feasibility** | **Medium** — commercial APIs are real and independent; free APIs require significant preprocessing. `scripts/onchain_preprocess_design.md` already proposes preprocessing pipeline (`dedup by ts`, `standardize epoch`, `hourly bucket resample`). Barrier is cost/licensing. |
| **Barriers** | **Cost/licensing**: Commercial feeds prohibit redistribution; audit use permitted; trading use requires enterprise agreement. **Rate limits**: CoinGecko free = 10-30/min; DefiLlama = generous but requires attribution; Blockchair free = 500/day. **Data quality**: CoinGecko is exchange-aggregated, not pure on-chain; DefiLlama is protocol-level aggregate; Blockchair is raw block data (requires feature engineering). **Integration**: different response schemas require adapter layer; existing pipeline design (`onchain_preprocess_design.py`) covers cleaning but not API fetch. **Synthetic risk**: real data, but derived metrics (e.g., MVRV) may correlate with price; independence depends on metric selection. |

---

## 4. Barriers summary (relevant to proposal execution)

| Barrier | Impact on 3 Paths | Mitigation / Recommendation |
|---------|-------------------|---------------------------|
| **API keys / auth missing** | Kalshi password (`?` in `.env`), Polymarket relayer path (`?idk`), Coinbase Pro endpoint broken. | Verify `/home/scott/Downloads/kalshi_api_key_20260701.txt` exists; complete `.env` fields; repair/replace Coinbase fetch (`rest_feed.py` or external SDK). Do not commit keys. |
| **Rate limits** | CoinGecko (10-30/min), DefiLlama (generous), Blockchair (500/day), Polymarket (undocumented but generous). | Implement caching (`data/feed_cache/` JSONL/CSV); exponential backoff in fetch scripts; batch downloads for historical backfill. |
| **Data rights / licensing** | Commercial feeds (CryptoQuant, Glassnode, Bloomberg) restrict redistribution; audit-only use generally permitted. | Confirm license terms before integrating into trading pipeline; document in `scripts/feed_extension_plan.md` and `AGENTS.md`. For audit-only, no licensing barrier if data is not redistributed. |
| **Synthetic / duplicate data** | All feeds may contain duplicates; prediction markets have fixed synthetic patterns; news feeds have dense batching; on-chain data has synthetic fixed blocks. | Apply existing filters consistently: `frequency-threshold` (on-chain); `60-min identity window` (PM); `(ts, title)` dedup (news); standardize epoch and hourly bucket resample. Verify independence counts (`scripts/selection_bias.py` or equivalent). |
| **Collection timeline** | Hourly feeds: 200 hours ~ 8.3 days. Daily feeds: 200 days ~ 6.5 months. | Prioritize hourly feeds (PM, news live) + historical backfill (archive dumps, commercial APIs) to bypass live timeline. Combine multiple markets/sources in parallel. |
| **Feature budget / multiplicity** | Adding feeds increases predictive feature count; Bonferroni corrected alpha becomes stricter. | Option 1: Expand feature budget (`audit_manifest.json` updates) — acceptable if independence groups documented. Option 2 (recommended): Aggregate new feeds into composite scores (single score per stream, reducing budget impact). For PM: aggregate 25 groups into 1 `implied_prob_delta`; for news: aggregate feeds into `sentiment_composite`; for on-chain: aggregate metrics into `onchain_flow_index`. |
| **Cost (monthly)** | CryptoQuant Pro ($99), Glassnode Studio ($799), Bloomberg ($2k+). | Start with free (Polymarket, RSS archives, CoinGecko, DefiLlama). Upgrade to CryptoQuant Pro ($99) only if audit requires strict independence and faster timeline. Glassnode reserved for advanced metric diversity only. |

---

## 5. Recommended execution sequence (concise)

1. **Week 1 — Prediction Markets (Path A)**: Complete `.env` auth (verify Kalshi file, set `POLYMARKET_RELAYER_CREDENTIALS_PATH`). Modify `unified_client.py` to poll Polymarket CLOB continuously; extend `prediction_market_filter.py` for live CLOB format. Start collecting 25+ market groups hourly. With backfill (30-90 days historical from Polymarket), reach >=200 independent observations within **1-2 weeks**.

2. **Week 1-2 — News Archives (Path B)**: Modify `news_nlp_pipeline.py` to fetch historical RSS (`?start=` or archive endpoints) from existing feeds + CoinDesk + CoinTelegraph. If archives provide 3+ months, news stream reaches 200+ observations in **1 batch run**. Begin live hourly collection in parallel.

3. **Week 2 — On-Chain Commercial (Path C)**: Subscribe to CryptoQuant Pro ($99/mo) or evaluate Glassnode Studio ($799/mo). Download historical metrics for BTC, ETH, SOL. Achieves >=200 observations in **1 day**. If budget blocked, start free CoinGecko + DefiLlama daily collection (target 6.5 months for full dataset; use historical CSV exports to accelerate).

4. **Ongoing — Monitor and document**: Maintain `git status` clean; update `scripts/feed_extension_plan.md` with new sources; document independence counts (`clean/` directory metrics); apply synthetic filters; verify `audit_manifest.json` feature budgets.

---

*Status: Ready for execution — Path A (Polymarket live) and Path B (news archive) can start immediately (no budget required). Path C requires $99/mo budget approval (CryptoQuant Pro) or acceptance of 6.5-month free timeline.*
