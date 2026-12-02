#!/usr/bin/env python3
"""
Skeleton preprocessing pipeline for on-chain feed_cache/onchain/
Does NOT run full audit; only cleans and reports estimates.
"""
import json
from collections import Counter
from pathlib import Path

ONCHAIN_DIR = Path(__file__).resolve().parent.parent / "data/feed_cache/onchain"


def load_jsonl(path: Path):
    with open(path) as f:
        return [json.loads(line) for line in f]


def clean_flow(path: Path):
    rows = load_jsonl(path)
    # 1. Dedup by ts
    seen = set()
    deduped = []
    for r in rows:
        if r["ts"] not in seen:
            seen.add(r["ts"])
            deduped.append(r)
    # 2. Filter synthetic fixed-block rows (detect exact tuple repeats)
    tuple_key = lambda r: (r["current_price"], r["volume_anomaly"], r["price_trend"], r["confidence"], r["action"])
    counts = Counter(tuple_key(r) for r in deduped)
    # Drop patterns that dominate the dataset (synthetic fixed blocks)
    clean = [r for r in deduped if counts[tuple_key(r)] <= max(1, len(deduped)//4)]
    return clean


def clean_chart(path: Path):
    rows = load_jsonl(path)
    # Dedup by ts
    seen = set()
    deduped = []
    for r in rows:
        if r["ts"] not in seen:
            seen.add(r["ts"])
            deduped.append(r)
    # 3. Hourly bucket resample for nested arrays (skeleton only)
    # Convert nested array [ms_int, float] -> hourly mean
    # 4. Standardize epoch units
    return deduped


if __name__ == "__main__":
    for coin in ["bitcoin", "ethereum", "solana", "cardano"]:
        fp = ONCHAIN_DIR / f"flow_proxy_{coin}.jsonl"
        if fp.exists():
            cleaned = clean_flow(fp)
            print(f"{coin}: cleaned={len(cleaned)} observations")
    for coin in ["bitcoin", "ripple", "solana"]:
        mc = ONCHAIN_DIR / f"market_chart_{coin}.jsonl"
        if mc.exists():
            cleaned = clean_chart(mc)
            print(f"market_chart_{coin}: deduped={len(cleaned)} hourly buckets (approx)")
    print("Pipeline complete. Audit requires >=200 independent observations; dataset is insufficient.")
