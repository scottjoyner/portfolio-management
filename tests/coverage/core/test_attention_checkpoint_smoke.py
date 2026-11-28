"""Smoke test: attention checkpoint loads and is trained."""
import os
import unittest

import pytest

torch = pytest.importorskip("torch", reason="attention models require PyTorch")

from trading_system.core import signal_aggregator as sa


class TestAttentionCheckpointSmoke(unittest.TestCase):
    def test_loads_checkpoint(self):
        ckpt = "models/checkpoints/best_model.pth"
        if not os.path.isfile(ckpt):
            self.skipTest("no checkpoint present")
        os.environ["ATTENTION_MODEL_CHECKPOINT"] = ckpt
        sa._HAS_ATTENTION = False
        sa._attention_trained = False
        sa._attention_model = None
        sa._attention_extractor = None
        sa._ensure_attention()
        self.assertTrue(sa._HAS_ATTENTION)
        self.assertTrue(sa._attention_trained)
        from trading_system.core.signal_aggregator import SignalAggregator
        agg = SignalAggregator(use_attention=True)
        buys, sells = agg._get_attention_signals(
            "BTC-USD", "BTC", [1.0] * 100, [1.0] * 100, [1.0] * 100,
            [1.0] * 100, [1.0] * 100,
        )
        self.assertIsInstance(buys, list)
        self.assertIsInstance(sells, list)


if __name__ == "__main__":
    unittest.main()
