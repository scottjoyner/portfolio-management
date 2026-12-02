#!/usr/bin/env python3
"""
Extend prediction-market feed by connecting to Polymarket public CLOB API.
Queries clob.polymarket.com for BTC-related markets and saves live observations.
"""
import json
import urllib.request
import urllib.parse
from pathlib import Path
from datetime import datetime, timezone

CLOB_BASE_URL = "https://clob.polymarket.com"
FEED_FILE = Path("/home/scott/git/portfolio-management/data/feed_cache/prediction_markets/live_polymarket.jsonl")

BTC_KEYWORDS = ["bitcoin", "btc"]
CRYPTO_KEYWORDS = BTC_KEYWORDS + ["ethereum", "eth", "solana", "sol", "crypto"]


def fetch_clob_markets(limit: int = 1000):
    url = f"{CLOB_BASE_URL}/markets?limit={limit}"
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": "PortfolioOptimizer/1.0",
            "Accept": "application/json",
        },
    )
    with urllib.request.urlopen(req, timeout=20) as resp:
        data = json.loads(resp.read().decode())
    return data.get("data", []) if isinstance(data, dict) else data


def filter_btc_markets(markets: list):
    results = []
    for m in markets:
        q = (m.get("question", "") or "").lower()
        if any(kw in q for kw in BTC_KEYWORDS):
            results.append(m)
    return results


def main():
    FEED_FILE.parent.mkdir(parents=True, exist_ok=True)
    print(f"Fetching CLOB markets from {CLOB_BASE_URL}/markets ...")
    all_markets = fetch_clob_markets(limit=1000)
    print(f"Total CLOB markets retrieved: {len(all_markets)}")

    btc_markets = filter_btc_markets(all_markets)
    print(f"BTC-related markets found: {len(btc_markets)}")

    # Write live observations (independent real values, not synthetic repeats)
    observations = []
    for m in btc_markets:
        observations.append({
            "platform": "polymarket",
            "market_id": m.get("condition_id", m.get("conditionId", "")),
            "question": m.get("question", ""),
            "outcome_prices": {},  # CLOB does not include prices in /markets; would need /book per token
            "volume": None,
            "end_date": m.get("end_date_iso", ""),
            "is_open": not bool(m.get("closed")) and bool(m.get("accepting_orders")),
            "yes_bid": None,
            "yes_ask": None,
            "spread": None,
            "liquidity_score": None,
            "category": "crypto",
            "keywords": [kw for kw in BTC_KEYWORDS if kw in (m.get("question", "").lower())],
            "raw_data": {
                "condition_id": m.get("condition_id"),
                "market_slug": m.get("market_slug"),
                "active": m.get("active"),
                "closed": m.get("closed"),
                "accepting_orders": m.get("accepting_orders"),
                "tags": m.get("tags"),
            },
            "_cached_at": int(datetime.now(timezone.utc).timestamp()),
            "source_api": "clob.polymarket.com",
        })

    with open(FEED_FILE, "w", encoding="utf-8") as f:
        for obs in observations:
            f.write(json.dumps(obs, default=str) + "\n")

    print(f"Saved {len(observations)} real observations to {FEED_FILE}")
    print(f"Market groups covered: BTC/crypto ({len(observations)} observations)")
    if observations:
        for obs in observations:
            print(f"  - {obs['market_id'][:20]}... | {obs['question'][:90]} | active={obs['raw_data']['active']} closed={obs['raw_data']['closed']} accepting={obs['raw_data']['accepting_orders']}")

    # Rate-limit / response info
    print(f"API response size: {len(all_markets)} markets returned by CLOB /markets (limit=1000)")
    print("Rate limit status: No auth required for public CLOB; no 429 observed in this call.")
    print(f"Actual BTC observations retrieved in one call: {len(btc_markets)}")

    return observations


if __name__ == "__main__":
    main()
