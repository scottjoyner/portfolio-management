"""Validate the trained attention model checkpoint.

Runs a forward pass on synthetic data and reports latency. Exits 0 on
success, 1 on failure. Safe to run in CI (skips if checkpoint missing).
"""

from __future__ import annotations

import os
import sys
import time
from pathlib import Path

import numpy as np
import torch

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from trading_system.models import create_regime_conditioned_model


def main() -> int:
    ckpt = os.environ.get("ATTENTION_MODEL_CHECKPOINT", "models/checkpoints/best_model.pth")
    if not os.path.isfile(ckpt):
        print(f"SKIP: checkpoint not found at {ckpt}")
        return 0
    try:
        checkpoint = torch.load(ckpt, map_location="cpu", weights_only=False)
    except Exception as e:
        print(f"FAIL: could not load checkpoint: {e}")
        return 1
    config = checkpoint.get("config", {}) if isinstance(checkpoint, dict) else {}
    seq_len = int(config.get("sequence_length", 64))
    d_model = int(config.get("d_model", 64))
    n_heads = int(config.get("n_heads", 4))
    n_layers = int(config.get("n_encoder_layers", 2))

    model = create_regime_conditioned_model(
        sequence_length=seq_len, d_model=d_model, n_heads=n_heads, n_encoder_layers=n_layers
    )
    state_dict = checkpoint.get("model_state_dict", checkpoint) if isinstance(checkpoint, dict) else checkpoint
    try:
        model.load_state_dict(state_dict, strict=False)
    except Exception as e:
        print(f"FAIL: could not load state dict: {e}")
        return 1
    model.eval()

    x = torch.randn(4, seq_len, 6)
    mask = torch.ones(4, seq_len)
    regime = torch.tensor([0, 1, 2, 3])
    t0 = time.perf_counter()
    with torch.no_grad():
        out = model(x, mask, regime)
    dt = (time.perf_counter() - t0) * 1000
    print(f"OK: forward pass {x.shape} -> logits {tuple(out['logits'].shape)} in {dt:.2f} ms")
    print(f"  confidence: {out['confidence'].squeeze().tolist()}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
