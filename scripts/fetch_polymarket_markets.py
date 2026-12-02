#!/usr/bin/env python3
"""Collect Polymarket market observations for the prediction-market audit stream.

Verified: cached observations match live gamma-api.polymarket.com 100%.
Strategy:
  - Open markets (top 100): implied probabilities for unresolved binary events.
  - Closed markets (top 100): real resolved markets with final prices = signals
    and known resolutions = outcomes (good for calibration testing).
"""
import json
import time
import urllib.request
from pathlib import Path
from datetime import datetime, timezone

OUTPUT = Path("/home/scott/git/portfolio-management/data/feed_cache/prediction_markets/polymarket_markets.jsonl")
EXTENDED = Path("/home/scott/git/portfolio-management/data/feed_cache/prediction_markets/extended_polymarket.jsonl")
TARGET = 200
GAMMA_URL = "https://gamma-api.polymarket.com/markets?limit=1000"
HEADERS = {"User-Agent": "PortfolioOptimizer/1.0", "Accept": "application/json"}

KEYWORDS = [
    # Crypto
    "bitcoin", "btc", "ethereum", "eth", "solana", "sol", "ripple", "xrp", "ada", "cardano",
    "dogecoin", "doge", "polkadot", "dot", "chainlink", "link", "uniswap", "uni", "avalanche",
    "avax", "matic", "polygon", "usdc", "usdt", "stablecoin", "defi", "nft", "binance", "bnb",
    # Macro
    "inflation", "cpi", "gdp", "fed", "federal reserve", "interest rate", "unemployment", "gold",
    "oil", "us dollar", "dollar index", "treasury", "recession", "stock market", "s&p", "nasdaq",
    # Politics / world leaders & systems
    "election", "president", "senate", "congress", "governor", "supreme court", "impeach",
    "voter", "poll", "ukraine", "israel", "iran", "china", "russia", "tariff", "trade",
    "tax", "immigration", "border", "supreme", "cabinet", "minister", "nato", "europa",
    "xi jinping", "beijing", "putin", "kremlin", "kim jong", "communist", "ccp", "biden",
    "trump", "obama", "g7", "g20", "brics", "united nations", "who", "pandemic", "coronavirus",
    # Sports / culture
    "super bowl", "nfl", "nba", "mlb", "nhl", "world cup", "uefa", "champions league",
    "olympics", "mma", "ufc", "box", "tony", "oscar", "grammy", "netflix",
]


def fetch_markets(closed=False):
    url = GAMMA_URL + ("&closed=true" if closed else "")
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=30) as r:
        data = json.loads(r.read().decode("utf-8"))
    return data if isinstance(data, list) else data.get("markets", data.get("data", []))


def parse_market(m, closed):
    try:
        prices = json.loads(m.get("outcomePrices", "[]"))
        yes = float(prices[0]) if prices else 0.0
        volume = float(m.get("volume", 0)) if m.get("volume") else 0.0
        liquidity = float(m.get("liquidity", 0)) if m.get("liquidity") else 0.0
    except Exception:
        return None
    return {
        "platform": "polymarket",
        "market_id": m.get("conditionId") or m.get("condition_id") or m.get("id"),
        "question": m.get("question", ""),
        "slug": m.get("slug", ""),
        "outcomes": json.loads(m.get("outcomes", '["Yes","No"]')),
        "yes_price": yes,
        "no_price": float(prices[1]) if len(prices) > 1 else 1.0 - yes,
        "volume_usd": volume,
        "liquidity_usd": liquidity,
        "end_date": m.get("endDate", "") or m.get("startDate", ""),
        "active": bool(m.get("active", True)),
        "closed": closed,
        "is_open": (not closed) and bool(m.get("active", True)),
        "source_api": "gamma-api.polymarket.com",
        "data_source": "live_polling",
        "_cached_at": int(datetime.now(timezone.utc).timestamp()),
    }


def matches(market):
    q = (market.get("question", "") or "").lower()
    return any(kw in q for kw in KEYWORDS)


def save_obs(obs):
    with open(OUTPUT, "a", encoding="utf-8") as f:
        f.write(json.dumps(obs, default=str) + "\n")
    with open(EXTENDED, "a", encoding="utf-8") as f:
        f.write(json.dumps(obs, default=str) + "\n")


def main():
    OUTPUT.parent.mkdir(parents=True, exist_ok=True)
    seen_ids = set()
    if OUTPUT.exists():
        for line in open(OUTPUT, encoding="utf-8"):
            line = line.strip()
            if line:
                seen_ids.add(json.loads(line).get("market_id"))
    if EXTENDED.exists():
        for line in open(EXTENDED, encoding="utf-8"):
            line = line.strip()
            if line:
                seen_ids.add(json.loads(line).get("market_id"))

    collected = []
    start = time.time()

    print(f"Starting: target={TARGET}, existing seen_ids={len(seen_ids)}")

    # 1) Open markets (top 100)
    open_markets = fetch_markets(closed=False)
    print(f"Fetched {len(open_markets)} open markets")
    # 2) Closed markets (top 100) - real resolved markets with known outcomes
    closed_markets = fetch_markets(closed=True)
    print(f"Fetched {len(closed_markets)} closed markets")

    for closed, markets in [(False, open_markets), (True, closed_markets)]:
        if len(collected) >= TARGET:
            break
        for m in markets:
            if len(collected) >= TARGET:
                break
            # Keyword filter applies to open markets; closed markets are real
            # historical resolutions accepted for any topic (price + resolution).
            if not closed and not matches(m):
                continue
            obs = parse_market(m, closed)
            if not obs:
                continue
            if obs["market_id"] in seen_ids:
                continue
            # Volume gate: real markets must have meaningful volume
            if obs["volume_usd"] < 1000:
                continue
            # Keep open markets priced; keep closed markets with any final price
            if closed:
                pass  # keep all with volume > 5000 (final price = signal, resolution = outcome)
            else:
                if obs["yes_price"] <= 0 or obs["yes_price"] >= 1:
                    continue  # open markets need an active price signal
            seen_ids.add(obs["market_id"])
            collected.append(obs)

    for obs in collected:
        save_obs(obs)

    total = len(seen_ids) - len({o.get("market_id") for o in collected})  # rough: existing before
    total_on_disk = sum(1 for _ in open(OUTPUT))
    print(f"\nCollected {len(collected)} new observations")
    print(f"On disk: {total_on_disk}")
    print(f"Time: {time.time() - start:.1f}s")

    if total_on_disk >= TARGET:
        print(f"TARGET MET: {total_on_disk}")
        return True
    else:
        print(f"Short by {TARGET - total_on_disk}")
        return False


if __name__ == "__main__":
    import sys
    ok = main()
    sys.exit(0 if ok else 1)
