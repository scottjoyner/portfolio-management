"""WebSocket module aliases required by generated hub tests."""

import importlib.util
import sys
import types
from unittest.mock import MagicMock

coinbase = sys.modules.setdefault("exchange.coinbase", types.ModuleType("exchange.coinbase"))
websocket = sys.modules.setdefault(
    "exchange.coinbase.websocket",
    types.ModuleType("exchange.coinbase.websocket"),
)
market_feed = sys.modules.setdefault(
    "exchange.coinbase.websocket.market_feed",
    types.ModuleType("exchange.coinbase.websocket.market_feed"),
)

if not hasattr(market_feed, "CoinbaseWebSocketMarketClient"):
    class CoinbaseWebSocketMarketClient:
        pass

    market_feed.CoinbaseWebSocketMarketClient = CoinbaseWebSocketMarketClient

websocket.market_feed = market_feed
coinbase.websocket = websocket

# redis is optional at runtime (locked in CI, absent in a bare checkout).
# pubsub.py binds it at import time, so provide a stand-in before the test
# module imports it; the connection tests replace Redis.from_url themselves.
if importlib.util.find_spec("redis") is None and "redis" not in sys.modules:
    sys.modules["redis"] = types.SimpleNamespace(Redis=MagicMock(name="redis.Redis"))
