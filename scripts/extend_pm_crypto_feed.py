#!/usr/bin/env python3
"""Extend the canonical Polymarket feed with live OPEN crypto markets.

Rationale (audit finding): the canonical 200-observation feed holds only closed
historical crypto markets plus one open keyword hit that is a substring false
positive ("Hegseth" contains "eth"). The PM -> crypto signal path is THIN.

Method:
  - Pull open events tagged `crypto` / `ethereum` / `solana` from
    gamma-api.polymarket.com/events (the /markets endpoint ignores tag_slug;
    tags live on events). Tags overlap (an event can carry several), so
    dedup by market_id is global across tags.
  - Keep nested markets that are active AND NOT closed (events can carry dead legs).
  - Reuse parse_market() from scripts.fetch_polymarket_markets for the exact
    canonical schema; dedup by market_id against the canonical + extended files.
  - Same gates as the original fetch: volume_usd >= 1000, interior yes price.
  - Dependence guard: cap 3 markets per event (price ladders are mutually
    exclusive legs of one event), prefer highest volume within the event.
  - Quote rows (bestBid/bestAsk -> yes_bid/yes_ask) go to the extended file only
    when 0 <= bid < ask <= 1; they join the audit on market_id.

Appends only; never rewrites existing rows. Network: live gamma-api polling.
"""
import json
import sys
import time
import urllib.request
from pathlib import Path

ROOT = Path("/home/scott/git/portfolio-management")
sys.path.insert(0, str(ROOT))

from scripts.fetch_polymarket_markets import parse_market  # noqa: E402 (exact canonical schema)

CANON = ROOT / "data/feed_cache/prediction_markets/polymarket_markets.jsonl"
EXT = ROOT / "data/feed_cache/prediction_markets/extended_polymarket.jsonl"
EVENTS_URL = "https://gamma-api.polymarket.com/events"
HEADERS = {"User-Agent": "PortfolioOptimizer/1.0", "Accept": "application/json"}
TAGS = ("crypto", "ethereum", "solana")
if len(sys.argv) > 1:  # e.g. `... solana` for a single-tag top-up pass
    TAGS = tuple(a.strip() for a in sys.argv[1].split(",") if a.strip()) or TAGS
MIN_VOLUME = 1000.0
PER_EVENT_CAP = 3
TARGET_NEW = 12


def fetch_events(tag, limit=100, offset=0):
    url = (f"{EVENTS_URL}?tag_slug={tag}&closed=false&limit={limit}&offset={offset}"
           f"&order=volume24hr&ascending=false")
    req = urllib.request.Request(url, headers=HEADERS)
    with urllib.request.urlopen(req, timeout=60) as r:
        d = json.loads(r.read().decode("utf-8"))
    return d if isinstance(d, list) else d.get("events", d.get("data", []))


def load_ids(path):
    ids = set()
    if path.exists():
        for line in open(path, encoding="utf-8"):
            line = line.strip()
            if line:
                try:
                    ids.add(json.loads(line).get("market_id"))
                except Exception:
                    pass
    return ids


def main():
    seen = load_ids(CANON) | load_ids(EXT)
    print(f"existing ids: {len(seen)}; canonical rows: {sum(1 for _ in open(CANON) if _.strip())}")
    new_canon, new_quotes = [], []
    skipped = {"dead_leg": 0, "dup": 0, "low_vol": 0, "edge_price": 0, "unparseable": 0}

    for tag in TAGS:
        if len(new_canon) >= TARGET_NEW:
            break
        for offset in (0, 100, 200):
            if len(new_canon) >= TARGET_NEW:
                break
            try:
                events = fetch_events(tag, limit=100, offset=offset)
            except Exception as e:
                print(f"tag {tag} offset {offset}: fetch failed ({type(e).__name__}: {e}); next tag")
                break
            if not events:
                break
            print(f"tag {tag} offset {offset}: {len(events)} events")
            for ev in events:
                if len(new_canon) >= TARGET_NEW:
                    break
                legs = ev.get("markets", []) or []
                live = [m for m in legs if m.get("active") and not m.get("closed")]
                skipped["dead_leg"] += len(legs) - len(live)
                # Prefer the most liquid legs within the event (dependence guard: cap).
                def vol(m):
                    try:
                        return float(m.get("volume") or 0)
                    except Exception:
                        return 0.0
                live.sort(key=vol, reverse=True)
                taken = 0
                for m in live:
                    if taken >= PER_EVENT_CAP or len(new_canon) >= TARGET_NEW:
                        break
                    obs = parse_market(m, closed=False)
                    if not obs:
                        skipped["unparseable"] += 1
                        continue
                    if obs["market_id"] in seen:
                        skipped["dup"] += 1
                        continue
                    if obs["volume_usd"] < MIN_VOLUME:
                        skipped["low_vol"] += 1
                        continue
                    if not 0 < obs["yes_price"] < 1:
                        skipped["edge_price"] += 1
                        continue
                    seen.add(obs["market_id"])
                    new_canon.append(obs)
                    taken += 1
                    try:
                        b = m.get("bestBid")
                        a = m.get("bestAsk")
                        b, a = (float(b), float(a)) if b is not None and a is not None else (None, None)
                    except (TypeError, ValueError):
                        b, a = None, None
                    if b is not None and a is not None and 0 <= b < a <= 1:
                        new_quotes.append({
                            "platform": "polymarket",
                            "market_id": obs["market_id"],
                            "question": obs["question"],
                            "yes_bid": b,
                            "yes_ask": a,
                            "spread": a - b,
                            "source_api": "gamma-api.polymarket.com/events",
                            "data_source": "live_polling",
                            "_cached_at": obs["_cached_at"],
                        })
            time.sleep(1)

    with open(CANON, "a", encoding="utf-8") as f:
        for o in new_canon:
            f.write(json.dumps(o, default=str) + "\n")
    with open(EXT, "a", encoding="utf-8") as f:
        for q in new_quotes:
            f.write(json.dumps(q, default=str) + "\n")
    print(f"appended {len(new_canon)} canonical + {len(new_quotes)} quote rows; skipped={skipped}")
    for o in new_canon[:20]:
        print(f"  + {o['yes_price']:.3f} | vol {o['volume_usd']:,.0f} | {(o['question'] or '')[:75]}")


if __name__ == "__main__":
    main()
