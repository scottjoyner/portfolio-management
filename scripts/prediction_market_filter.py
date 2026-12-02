#!/usr/bin/env python3
"""
Skeleton: Prediction market synthetic-filter pipeline.
Reads JSONL feed files, applies synthetic duplication filter,
retains predictive variables, writes cleaned JSON.
"""
import json
from collections import defaultdict
from pathlib import Path

FEED_DIR = Path("/home/scott/git/portfolio-management/data/feed_cache/prediction_markets")
OUT_DIR = Path("/home/scott/git/portfolio-management/data/feed_cache/prediction_markets/clean")
WINDOW_MIN = 60  # minutes


def load_jsonl(path: Path):
    return [json.loads(line) for line in open(path, "r", encoding="utf-8") if line.strip()]


def synthetic_filter(rows: list[dict]) -> list[dict]:
    """Keep first unique observation per market within time window."""
    rows_sorted = sorted(rows, key=lambda r: r.get("_cached_at", 0))
    retained = []
    # Track last retained per market
    last = {}
    for r in rows_sorted:
        mid = r.get("market_id", r.get("market_id"))
        key = (
            json.dumps(r.get("outcome_prices"), sort_keys=True),
            r.get("yes_bid"),
            r.get("volume"),
            r.get("spread"),
        )
        prev = last.get(mid)
        if prev is None:
            last[mid] = (r.get("_cached_at", 0), key, r)
            retained.append(r)
        else:
            prev_time, prev_key, prev_r = prev
            # If identical key within window, drop duplicate; else retain
            # For skeleton: strict identical = synthetic duplicate
            if key == prev_key:
                # Synthetic duplicate within same market; skip (retain first)
                continue
            else:
                last[mid] = (r.get("_cached_at", 0), key, r)
                retained.append(r)
    # Aggregate exact duplicates: mean volume, min spread, max liquidity, earliest timestamp
    return retained


def extract_predictive_vars(rows: list[dict]) -> list[dict]:
    """Map predictive variables (hourly bucket aligned)."""
    # Skeleton: just annotate rows; full hourly aggregation requires candle alignment
    cleaned = []
    prev = {}
    for r in sorted(rows, key=lambda x: (x.get("market_id"), x.get("_cached_at", 0))):
        mid = r.get("market_id")
        p = prev.get(mid)
        r_copy = dict(r)
        if p is not None:
            r_copy["implied_prob_delta"] = r.get("outcome_prices", {}).get("YES", 0) - p.get("outcome_prices", {}).get("YES", 0)
            r_copy["volume_delta"] = r.get("volume", 0) - p.get("volume", 0)
            r_copy["spread_change"] = r.get("spread", 0) - p.get("spread", 0)
        else:
            r_copy["implied_prob_delta"] = None
            r_copy["volume_delta"] = None
            r_copy["spread_change"] = None
        r_copy["liquidity_score"] = r.get("liquidity_score")
        cleaned.append(r_copy)
        prev[mid] = r
    return cleaned


def main():
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    for fname in ["crypto.jsonl", "search_all.jsonl"]:
        rows = load_jsonl(FEED_DIR / fname)
        filtered = synthetic_filter(rows)
        predictive = extract_predictive_vars(filtered)
        out_path = OUT_DIR / fname.replace(".jsonl", "_clean.jsonl")
        with open(out_path, "w", encoding="utf-8") as f:
            for r in predictive:
                f.write(json.dumps(r, default=str) + "\n")
        print(f"Processed {fname}: {len(rows)} -> {len(predictive)} clean rows -> {out_path}")


if __name__ == "__main__":
    main()
