#!/usr/bin/env python3
"""
Training Script for Attention Decision Models
==============================================

Trains the regime-conditioned attention model on historical market data
with regime labels from the Rust regime detector.

Usage:
    python train_attention_model.py --data-dir /path/to/data --epochs 50 --batch-size 32
    python train_attention_model.py --symbols BTC-USD,ETH-USD,SOL-USD --regime-detector rust
"""

from __future__ import annotations
import argparse
import os
import sys
from pathlib import Path
from typing import List, Tuple, Dict, Any, Optional

import numpy as np
import torch
import torch.nn as nn
import torch.optim as optim
from torch.utils.data import Dataset, DataLoader, random_split
from tqdm import tqdm

# Add project root to path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from trading_system.models import (
    create_regime_conditioned_model,
    AttentionDecisionConfig,
    REGIME_LABELS,
)
from trading_system.models.feature_extraction import (
    create_feature_extractor,
    MarketFeatureExtractor,
)
from trading_system.core.signal_aggregator import _ensure_attention


class MarketDataset(Dataset):
    """Dataset for training attention models on market data with regime labels."""
    
    def __init__(
        self,
        sequences: np.ndarray,      # (n_samples, seq_len, n_features)
        masks: np.ndarray,          # (n_samples, seq_len)
        regime_ids: np.ndarray,     # (n_samples,)
        labels: np.ndarray,         # (n_samples,) - 0=SELL, 1=HOLD, 2=BUY
    ):
        self.sequences = torch.from_numpy(sequences).float()
        self.masks = torch.from_numpy(masks).float()
        self.regime_ids = torch.from_numpy(regime_ids).long()
        self.labels = torch.from_numpy(labels).long()
        
    def __len__(self) -> int:
        return len(self.sequences)
    
    def __getitem__(self, idx: int) -> Tuple[torch.Tensor, torch.Tensor, torch.Tensor, torch.Tensor]:
        return self.sequences[idx], self.masks[idx], self.regime_ids[idx], self.labels[idx]


def compute_labels_from_returns(
    closes: np.ndarray,
    horizon: int = 5,
    threshold: float = 0.01,
) -> np.ndarray:
    """
    Compute labels from future returns.
    
    Args:
        closes: Close prices
        horizon: Number of bars to look ahead
        threshold: Return threshold for BUY/SELL (else HOLD)
        
    Returns:
        Labels: 0=SELL, 1=HOLD, 2=BUY
    """
    n = len(closes)
    labels = np.ones(n, dtype=np.int64)  # Default HOLD
    
    for i in range(n - horizon):
        future_return = (closes[i + horizon] - closes[i]) / closes[i]
        if future_return > threshold:
            labels[i] = 2  # BUY
        elif future_return < -threshold:
            labels[i] = 0  # SELL
        # else: HOLD (1)
        
    # Last horizon samples get no label (set to HOLD)
    labels[-horizon:] = 1
    
    return labels


def detect_regime(
    closes: np.ndarray,
    highs: np.ndarray,
    lows: np.ndarray,
    volumes: np.ndarray,
) -> np.ndarray:
    """
    Detect regime for each timestep using simplified rules.
    In production, this would use the Rust regime detector.
    """
    n = len(closes)
    regime_ids = np.full(n, 7, dtype=np.int64)  # Default: unknown
    
    # Simple regime detection for training data
    # This is a placeholder - in production use rust_core.detect_regime_py
    for i in range(50, n):
        # Calculate simple indicators
        sma_20 = np.mean(closes[i-20:i])
        sma_50 = np.mean(closes[i-50:i])
        returns = np.diff(closes[i-20:i]) / closes[i-20:i-1]
        volatility = np.std(returns)
        momentum = (closes[i] - closes[i-10]) / closes[i-10]
        
        # Simple classification
        if volatility > 0.03:
            regime_ids[i] = 5  # high_volatility
        elif volatility < 0.005:
            regime_ids[i] = 6  # low_volatility
        elif sma_20 > sma_50 * 1.02 and momentum > 0.02:
            regime_ids[i] = 0  # strong_uptrend
        elif sma_20 > sma_50 and momentum > 0:
            regime_ids[i] = 1  # weak_uptrend
        elif sma_20 < sma_50 * 0.98 and momentum < -0.02:
            regime_ids[i] = 4  # strong_downtrend
        elif sma_20 < sma_50 and momentum < 0:
            regime_ids[i] = 3  # weak_downtrend
        else:
            regime_ids[i] = 2  # ranging
            
    return regime_ids


def prepare_training_data(
    opens: np.ndarray,
    highs: np.ndarray,
    lows: np.ndarray,
    closes: np.ndarray,
    volumes: np.ndarray,
    sequence_length: int = 64,
    horizon: int = 5,
    threshold: float = 0.01,
) -> Tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray]:
    """
    Prepare training data from OHLCV arrays.
    
    Returns:
        sequences: (n_samples, seq_len, n_features)
        masks: (n_samples, seq_len)
        regime_ids: (n_samples,)
        labels: (n_samples,) - 0=SELL, 1=HOLD, 2=BUY
    """
    n = len(closes)
    
    # Extract features on FULL data first (need at least 70 bars for feature computation)
    extractor = create_feature_extractor(
        feature_dim=6,
        sequence_length=n,  # Use full length for feature extraction
    )
    
    # Extract features on full data
    full_features = extractor.extract_features(
        opens, highs, lows, closes, volumes
    )
    full_features = extractor.normalize_batch(full_features[None, ...])[0]
    # Mask is all ones for full data
    full_mask = np.ones(n, dtype=np.float32)
    
    # Compute labels
    labels = compute_labels_from_returns(closes, horizon, threshold)
    
    # Detect regimes
    regime_ids = detect_regime(closes, highs, lows, volumes)
    
    # Build sequences by slicing the pre-computed features
    sequences = []
    masks = []
    seq_regimes = []
    seq_labels = []
    
    for i in range(n - sequence_length - horizon):
        sequences.append(full_features[i:i+sequence_length])
        masks.append(full_mask[i:i+sequence_length])
        seq_regimes.append(regime_ids[i + sequence_length - 1])
        seq_labels.append(labels[i + sequence_length - 1])
        
    return (
        np.array(sequences),
        np.array(masks),
        np.array(seq_regimes),
        np.array(seq_labels),
    )


def train_epoch(
    model: nn.Module,
    dataloader: DataLoader,
    optimizer: optim.Optimizer,
    criterion: nn.Module,
    device: torch.device,
    regime_weight: float = 0.5,
) -> Dict[str, float]:
    """Train for one epoch."""
    model.train()
    total_loss = 0.0
    correct = 0
    total = 0
    
    for sequences, masks, regime_ids, labels in tqdm(dataloader, desc="Training"):
        sequences = sequences.to(device)
        masks = masks.to(device)
        regime_ids = regime_ids.to(device)
        labels = labels.to(device)
        
        optimizer.zero_grad()
        
        # Forward pass
        output = model(sequences, masks, regime_ids)
        logits = output['logits']
        
        # Compute loss
        loss = criterion(logits, labels)
        
        # Backward pass
        loss.backward()
        optimizer.step()
        
        total_loss += loss.item()
        preds = logits.argmax(dim=-1)
        correct += (preds == labels).sum().item()
        total += labels.size(0)
        
    return {
        'loss': total_loss / len(dataloader),
        'accuracy': correct / total if total > 0 else 0.0,
    }


def validate(
    model: nn.Module,
    dataloader: DataLoader,
    criterion: nn.Module,
    device: torch.device,
) -> Dict[str, float]:
    """Validate the model."""
    model.eval()
    total_loss = 0.0
    correct = 0
    total = 0
    
    with torch.no_grad():
        for sequences, masks, regime_ids, labels in tqdm(dataloader, desc="Validation"):
            sequences = sequences.to(device)
            masks = masks.to(device)
            regime_ids = regime_ids.to(device)
            labels = labels.to(device)
            
            output = model(sequences, masks, regime_ids)
            logits = output['logits']
            
            loss = criterion(logits, labels)
            
            total_loss += loss.item()
            preds = logits.argmax(dim=-1)
            correct += (preds == labels).sum().item()
            total += labels.size(0)
            
    return {
        'loss': total_loss / len(dataloader),
        'accuracy': correct / total if total > 0 else 0.0,
    }


def main():
    parser = argparse.ArgumentParser(description="Train attention decision model")
    parser.add_argument('--data-dir', type=str, default='data/market_data',
                        help='Directory containing OHLCV data files')
    parser.add_argument('--symbols', type=str, default='BTC-USD,ETH-USD,SOL-USD',
                        help='Comma-separated list of symbols to train on')
    parser.add_argument('--epochs', type=int, default=50,
                        help='Number of training epochs')
    parser.add_argument('--batch-size', type=int, default=32,
                        help='Batch size')
    parser.add_argument('--lr', type=float, default=1e-3,
                        help='Learning rate')
    parser.add_argument('--sequence-length', type=int, default=64,
                        help='Sequence length')
    parser.add_argument('--d-model', type=int, default=64,
                        help='Model dimension')
    parser.add_argument('--n-heads', type=int, default=4,
                        help='Number of attention heads')
    parser.add_argument('--n-layers', type=int, default=2,
                        help='Number of encoder layers')
    parser.add_argument('--horizon', type=int, default=5,
                        help='Prediction horizon (bars)')
    parser.add_argument('--threshold', type=float, default=0.01,
                        help='Return threshold for BUY/SELL')
    parser.add_argument('--val-split', type=float, default=0.2,
                        help='Validation split ratio')
    parser.add_argument('--output-dir', type=str, default='models/checkpoints',
                        help='Output directory for checkpoints')
    parser.add_argument('--device', type=str, default='auto',
                        help='Device (cpu, cuda, auto)')
    parser.add_argument('--resume', type=str, default=None,
                        help='Resume from checkpoint')
    
    args = parser.parse_args()
    
    # Setup device
    if args.device == 'auto':
        device = torch.device('cuda' if torch.cuda.is_available() else 'cpu')
    else:
        device = torch.device(args.device)
    print(f"Using device: {device}")
    
    # Create output directory
    output_dir = Path(args.output_dir)
    output_dir.mkdir(parents=True, exist_ok=True)
    
    # Parse symbols
    symbols = [s.strip() for s in args.symbols.split(',')]
    
    # Load data for each symbol
    print("Loading data...")
    all_sequences = []
    all_masks = []
    all_regimes = []
    all_labels = []
    
    for symbol in symbols:
        # Try to load from CSV
        candidates = [Path(args.data_dir) / f"{symbol}.csv",
                      Path(args.data_dir) / f"{symbol.replace('-USD','').lower()}_real_hourly.csv",
                      Path(args.data_dir) / f"{symbol.replace('-USD','').lower()}.csv",
                      Path("data/btc_real_hourly.csv")]
        data_file = None
        for c in candidates:
            if c.exists():
                data_file = c
                break
        loaded = False
        if data_file.exists():
            try:
                import csv
                rows = list(csv.DictReader(open(data_file)))
                if rows and all(k in rows[0] for k in ("open", "high", "low", "close", "volume")):
                    opens = np.array([float(r["open"]) for r in rows], dtype=np.float64)
                    highs = np.array([float(r["high"]) for r in rows], dtype=np.float64)
                    lows = np.array([float(r["low"]) for r in rows], dtype=np.float64)
                    closes = np.array([float(r["close"]) for r in rows], dtype=np.float64)
                    volumes = np.array([float(r["volume"]) for r in rows], dtype=np.float64)
                    loaded = True
                    print(f"  Loaded {len(rows)} rows from {data_file}")
            except Exception as e:
                print(f"  Failed to load CSV {data_file}: {e}")
        if not loaded:
            # Fallback synthetic
            print(f"  No usable CSV for {symbol}; generating synthetic data")
            n = 1000
            closes = 100 + np.cumsum(np.random.randn(n) * 0.5)
            opens = np.roll(closes, 1)
            opens[0] = closes[0]
            highs = closes + np.abs(np.random.randn(n) * 0.3)
            lows = closes - np.abs(np.random.randn(n) * 0.3)
            volumes = np.random.uniform(1000, 5000, n)

        sequences, masks, regimes, labels = prepare_training_data(
            opens, highs, lows, closes, volumes,
            sequence_length=args.sequence_length,
            horizon=args.horizon,
            threshold=args.threshold,
        )
        
        all_sequences.append(sequences)
        all_masks.append(masks)
        all_regimes.append(regimes)
        all_labels.append(labels)
        
    if not all_sequences:
        print("No data loaded. Exiting.")
        return
        
    # Concatenate all data
    sequences = np.concatenate(all_sequences, axis=0)
    masks = np.concatenate(all_masks, axis=0)
    regimes = np.concatenate(all_regimes, axis=0)
    labels = np.concatenate(all_labels, axis=0)
    
    print(f"Total samples: {len(sequences)}")
    print(f"Label distribution: {np.bincount(labels)}")
    print(f"Regime distribution: {np.bincount(regimes, minlength=8)}")
    
    # Create dataset
    dataset = MarketDataset(sequences, masks, regimes, labels)
    
    # Split train/val
    val_size = int(len(dataset) * args.val_split)
    train_size = len(dataset) - val_size
    train_dataset, val_dataset = random_split(dataset, [train_size, val_size])
    
    train_loader = DataLoader(train_dataset, batch_size=args.batch_size, shuffle=True, num_workers=0)
    val_loader = DataLoader(val_dataset, batch_size=args.batch_size, shuffle=False, num_workers=0)
    
    # Create model
    config = AttentionDecisionConfig(
        sequence_length=args.sequence_length,
        d_model=args.d_model,
        n_heads=args.n_heads,
        n_encoder_layers=args.n_layers,
        use_regime_conditioning=True,
    )
    model = create_regime_conditioned_model(
        sequence_length=args.sequence_length,
        d_model=args.d_model,
        n_heads=args.n_heads,
        n_encoder_layers=args.n_layers,
    )
    model.to(device)
    
    # Resume from checkpoint if specified
    start_epoch = 0
    if args.resume:
        checkpoint = torch.load(args.resume, map_location=device)
        model.load_state_dict(checkpoint['model_state_dict'])
        start_epoch = checkpoint['epoch'] + 1
        print(f"Resumed from epoch {start_epoch}")
    
    # Loss and optimizer
    criterion = nn.CrossEntropyLoss()
    optimizer = optim.AdamW(model.parameters(), lr=args.lr, weight_decay=1e-4)
    scheduler = optim.lr_scheduler.CosineAnnealingLR(optimizer, T_max=args.epochs)
    
    # Training loop
    best_val_acc = 0.0
    
    for epoch in range(start_epoch, args.epochs):
        print(f"\nEpoch {epoch+1}/{args.epochs}")
        
        # Train
        train_metrics = train_epoch(model, train_loader, optimizer, criterion, device)
        
        # Validate
        val_metrics = validate(model, val_loader, criterion, device)
        
        scheduler.step()
        
        print(f"Train: Loss={train_metrics['loss']:.4f}, Acc={train_metrics['accuracy']:.4f}")
        print(f"Val:   Loss={val_metrics['loss']:.4f}, Acc={val_metrics['accuracy']:.4f}")
        
        # Save best model
        if val_metrics['accuracy'] > best_val_acc:
            best_val_acc = val_metrics['accuracy']
            checkpoint_path = output_dir / f"best_model.pth"
            torch.save({
                'epoch': epoch,
                'model_state_dict': model.state_dict(),
                'optimizer_state_dict': optimizer.state_dict(),
                'val_accuracy': val_metrics['accuracy'],
                'config': config.__dict__,
            }, checkpoint_path)
            print(f"Saved best model to {checkpoint_path}")
            
        # Save periodic checkpoint
        if (epoch + 1) % 10 == 0:
            checkpoint_path = output_dir / f"checkpoint_epoch_{epoch}.pth"
            torch.save({
                'epoch': epoch,
                'model_state_dict': model.state_dict(),
                'optimizer_state_dict': optimizer.state_dict(),
                'val_accuracy': val_metrics['accuracy'],
                'config': config.__dict__,
            }, checkpoint_path)
            
    print(f"\nTraining complete! Best validation accuracy: {best_val_acc:.4f}")
    
    # Export final model to ONNX (optional; requires onnxscript)
    try:
        import onnxscript  # noqa: F401
    except ImportError:
        print("Skipping ONNX export (onnxscript not installed).")
        return
    print("Exporting to ONNX...")
    model.eval()
    sample_input = torch.randn(1, args.sequence_length, 6).to(device)
    sample_regime = torch.tensor([0]).to(device)
    
    onnx_path = output_dir / "attention_model.onnx"
    try:
        torch.onnx.export(
            model,
            (sample_input, sample_regime),
            str(onnx_path),
            export_params=True,
            opset_version=17,
            do_constant_folding=True,
            input_names=['input', 'regime_ids'],
            output_names=['logits', 'confidence'],
            dynamic_axes={
                'input': {0: 'batch', 1: 'sequence'},
                'regime_ids': {0: 'batch'},
                'logits': {0: 'batch'},
                'confidence': {0: 'batch'},
            },
        )
        print(f"Exported ONNX model to {onnx_path}")
    except Exception as e:
        print(f"ONNX export failed (non-fatal): {e}")


if __name__ == '__main__':
    main()