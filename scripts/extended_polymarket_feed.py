#!/usr/bin/env python3
"""
Extended Polymarket feed collector that polls repeatedly to gather ≥200 real observations.
Uses Gamma API for rich market data (prices, volumes, bid/ask) and saves in append mode.
"""
import json
import time
from pathlib import Path
from datetime import datetime, timezone
import sys

sys.path.insert(0, "/home/scott/git/portfolio-management")

from event_markets.polymarket_client import PolymarketClient

# Configuration
EXTENDED_FEED_FILE = Path("/home/scott/git/portfolio-management/data/feed_cache/prediction_markets/extended_polymarket.jsonl")
TARGET_OBSERVATIONS = 200
DELAY_BETWEEN_CALLS = 2.0  # seconds to respect rate limits
MAX_CALLS_PER_CATEGORY = 5  # Limit calls per category per cycle
CATEGORIES = {
    "crypto": ["bitcoin", "btc", "ethereum", "eth", "solana", "sol"],
    "macro": ["inflation", "cpi", "gdp", "fed", "interest rate", "unemployment"],
    "politics": ["election", "president", "senate", "congress", "democrat", "republican"],
    "sports": ["super bowl", "world cup", "nba", "nfl", "fifa", "olympics"],
    "crypto_wide": ["crypto", "cryptocurrency", "defi", "token", "coin"]
}

def fetch_markets_by_keywords(client, keywords, limit=50):
    """Fetch markets matching keywords using Gamma API."""
    try:
        # Fetch all open markets first
        all_markets = client.fetch_markets(limit=200, closed=False)
        if not all_markets:
            return []
        
        # Filter by keywords
        filtered = []
        for market in all_markets:
            question_lower = market.question.lower()
            if any(keyword in question_lower for keyword in keywords):
                filtered.append(market)
        
        # Sort by volume (highest first) and limit
        filtered.sort(key=lambda m: m.volume, reverse=True)
        return filtered[:limit]
    except Exception as e:
        print(f"Error fetching markets for keywords {keywords}: {e}")
        return []

def market_to_observation(market):
    """Convert a PolymarketMarket to observation dict for JSONL."""
    return {
        "platform": "polymarket",
        "market_id": market.condition_id,
        "question": market.question,
        "outcomes": market.outcomes,
        "outcome_prices": market.outcome_prices,
        "volume": market.volume,
        "end_date": market.end_date_iso,
        "is_open": market.accepting_orders and not market.closed,
        "yes_bid": market.yes_bid,
        "yes_ask": market.yes_ask,
        "spread": market.spread,
        "liquidity_score": 0.0,  # Not available in base PolymarketMarket, would need order book call
        "category": "polymarket_gamma",
        "keywords": [kw for kw in ["bitcoin", "btc", "ethereum", "eth", "solana", "sol"] 
                    if kw in market.question.lower()],
        "raw_data": {
            "condition_id": market.condition_id,
            "slug": market.ticker,
            "active": market.accepting_orders,
            "closed": market.closed,
            "accepting_orders": market.accepting_orders,
            "best_bid": market.yes_bid,
            "best_ask": market.yes_ask,
            "spread": market.spread,
            "liquidity": 0.0,
            "volume_24hr": getattr(market, 'volume24hr', None),
            "volume": market.volume
        },
        "_cached_at": int(datetime.now(timezone.utc).timestamp()),
        "source_api": "gamma-api.polymarket.com",
        "data_source": "extended_polling"
    }

def is_synthetic_data(existing_observations, new_observation):
    """
    Check if new observation appears synthetic (fixed values across calls).
    Returns True if likely synthetic, False if appears real.
    """
    market_id = new_observation["market_id"]
    
    # Find previous observations for this market
    prev_obs = [obs for obs in existing_observations 
                if obs.get("market_id") == market_id]
    
    if not prev_obs:
        # First time seeing this market - assume real
        return False
    
    # Check if key fields are identical across observations
    # For real data, prices/volume should vary somewhat
    latest = prev_obs[-1]  # Most recent
    
    # Check if critical fields are exactly the same
    same_price = (latest.get("outcome_prices") == new_observation.get("outcome_prices"))
    same_volume = (latest.get("volume") == new_observation.get("volume"))
    same_bid = (latest.get("yes_bid") == new_observation.get("yes_bid"))
    same_ask = (latest.get("yes_ask") == new_observation.get("yes_ask"))
    
    # If all key metrics are identical, likely synthetic/stale
    if same_price and same_volume and same_bid and same_ask:
        return True
    
    return False

def load_existing_observations(filepath):
    """Load existing observations from JSONL file."""
    observations = []
    if filepath.exists():
        try:
            with open(filepath, "r", encoding="utf-8") as f:
                for line in f:
                    line = line.strip()
                    if line:
                        observations.append(json.loads(line))
        except Exception as e:
            print(f"Warning: Could not read existing observations: {e}")
    return observations

def save_observation(observation, filepath):
    """Append a single observation to JSONL file."""
    filepath.parent.mkdir(parents=True, exist_ok=True)
    with open(filepath, "a", encoding="utf-8") as f:
        f.write(json.dumps(observation, default=str) + "\n")

def main():
    print("=== Extended Polymarket CLOB Polling ===")
    print(f"Target: ≥{TARGET_OBSERVATIONS} real observations")
    print(f"Delay between API calls: {DELAY_BETWEEN_CALLS}s")
    print(f"Output file: {EXTENDED_FEED_FILE}")
    print()
    
    # Initialize client and load existing data
    client = PolymarketClient()
    existing_observations = load_existing_observations(EXTENDED_FEED_FILE)
    print(f"Loaded {len(existing_observations)} existing observations")
    
    # Counters
    total_collected = len(existing_observations)
    unique_market_groups = set()
    calls_made = 0
    synthetic_filtered = 0
    start_time = time.time()
    
    # Continue polling until we reach target
    while total_collected < TARGET_OBSERVATIONS:
        print(f"\n--- Cycle {calls_made // len(CATEGORIES) + 1} ---")
        print(f"Collected: {total_collected}/{TARGET_OBSERVATIONS} observations")
        
        # Process each category
        for category_name, keywords in CATEGORIES.items():
            if total_collected >= TARGET_OBSERVATIONS:
                break
                
            print(f"  Fetching {category_name} markets...")
            
            # Fetch markets for this category
            markets = fetch_markets_by_keywords(client, keywords, limit=25)
            calls_made += 1
            
            if not markets:
                print(f"    No markets found for {category_name}")
                time.sleep(DELAY_BETWEEN_CALLS)
                continue
            
            print(f"    Found {len(markets)} markets")
            
            # Process each market
            for market in markets:
                if total_collected >= TARGET_OBSERVATIONS:
                    break
                
                # Convert to observation
                observation = market_to_observation(market)
                
                # Apply synthetic filter
                if is_synthetic_data(existing_observations, observation):
                    synthetic_filtered += 1
                    continue
                
                # Save observation
                save_observation(observation, EXTENDED_FEED_FILE)
                existing_observations.append(observation)
                total_collected += 1
                
                # Track unique market groups
                unique_market_groups.add(market.condition_id[:16])  # First 16 chars of condition_id
                
                # Print progress for first few observations
                if total_collected <= 10 or total_collected % 50 == 0:
                    print(f"    ✓ Saved: {market.question[:50]}... | "
                          f"Vol: ${market.volume:,.0f} | "
                          f"Prices: {market.outcome_prices}")
            
            # Rate limiting delay
            if total_collected < TARGET_OBSERVATIONS:
                time.sleep(DELAY_BETWEEN_CALLS)
    
    # Final statistics
    end_time = time.time()
    duration = end_time - start_time
    
    print(f"\n=== Collection Complete ===")
    print(f"Total observations collected: {total_collected}")
    print(f"Unique market groups: {len(unique_market_groups)}")
    print(f"API calls made: {calls_made}")
    print(f"Synthetic observations filtered: {synthetic_filtered}")
    print(f"Time elapsed: {duration:.1f} seconds")
    print(f"Rate: {total_collected/duration:.1f} observations/second")
    print(f"Output saved to: {EXTENDED_FEED_FILE}")
    
    # Verification: Check if we reached target
    if total_collected >= TARGET_OBSERVATIONS:
        print(f"✅ SUCCESS: Reached target of ≥{TARGET_OBSERVATIONS} observations")
    else:
        print(f"❌ FAILED: Only collected {total_collected} observations")
    
    # Show sample of recent observations
    print(f"\n=== Sample of Recent Observations ===")
    recent_obs = existing_observations[-5:] if len(existing_observations) >= 5 else existing_observations
    for i, obs in enumerate(recent_obs, 1):
        print(f"{i}. {obs['question'][:60]}...")
        print(f"   ID: {obs['market_id'][:16]}... | "
              f"Vol: ${obs['volume']:,.0f} | "
              f"Prices: {obs['outcome_prices']}")
    
    return total_collected >= TARGET_OBSERVATIONS

if __name__ == "__main__":
    success = main()
    exit(0 if success else 1)