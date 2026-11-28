# Attention-Based Decision Models for Trading

## Overview

This document describes the attention-based decision models ("tiny decision makers") implemented for the portfolio management system. These models use lightweight transformer architectures to process market OHLCV data and generate trading decisions (BUY/SELL/HOLD) with confidence scores.

## Architecture

### Core Components

```
┌─────────────────────────────────────────────────────────────────┐
│                    Attention Decision Model                      │
├─────────────────────────────────────────────────────────────────┤
│                                                                  │
│  Market OHLCV Data (batch, seq_len, 5)                         │
│           │                                                      │
│           ▼                                                      │
│  ┌─────────────────────┐    ┌─────────────────────┐            │
│  │  Feature Extraction │───▶│  MarketAttention    │            │
│  │  (Normalization,    │    │  Encoder            │            │
│  │   Technical Ind.)  │    │  (Transformer)      │            │
│  └─────────────────────┘    └──────────┬──────────┘            │
│                                        │                        │
│                                        ▼                        │
│                              ┌─────────────────────┐            │
│                              │   Decision Head     │            │
│                              │  (MLP + Sigmoid)    │            │
│                              └──────────┬──────────┘            │
│                                        │                        │
│                    ┌───────────────────┼───────────────────┐   │
│                    ▼                   ▼                   ▼   │
│              Decision Logits      Confidence           Probs  │
│              (BUY/SELL/HOLD)        Score                     │
│                                                                  │
└─────────────────────────────────────────────────────────────────┘
```

### 1. MarketAttentionEncoder

The encoder uses a multi-head self-attention mechanism (Transformer encoder) to process sequential market data:

- **Input Projection**: Projects OHLCV features (5 dimensions) to model dimension (d_model=64)
- **Positional Encoding**: Learnable positional embeddings for temporal awareness
- **Transformer Encoder**: 2-layer encoder with 4 attention heads, GELU activation, pre-norm
- **Output**: Contextualized representations of shape (batch, seq_len, d_model)

### 2. Decision Head

A lightweight MLP that maps the encoded representation to trading decisions:

- **Architecture**: 2 hidden layers (32 units each) with GELU + Dropout
- **Output Heads**: 
  - Decision logits (3 classes: SELL, HOLD, BUY)
  - Confidence score (sigmoid, 0-1)
- **Thresholding**: Configurable confidence threshold for action generation

### 3. Feature Extraction

Converts raw OHLCV data into normalized features:

- **Returns**: Normalized by rolling volatility
- **Log Returns**: Log returns normalized by volatility  
- **Volatility**: Rolling standard deviation of returns (capped)
- **Volume Ratio**: Current volume / rolling average volume (log scale)
- **Price Position**: Position within recent high/low range (-0.5 to 0.5)
- **Momentum**: Price change over N periods (scaled and clipped)

## Integration Points

### Strategy Registry

Four attention strategy variants are registered:

| Strategy ID | Confidence Threshold | Sequence Length | Model Size | Use Case |
|-------------|---------------------|-----------------|------------|----------|
| `attention_decision` | 0.60 | 64 | 64/4/2 | Balanced |
| `attention_decision_conservative` | 0.75 | 64 | 64/4/2 | Low noise |
| `attention_decision_aggressive` | 0.50 | 64 | 64/4/2 | High frequency |
| `attention_decision_fast` | 0.55 | 32 | 32/2/1 | Low latency |

### Signal Aggregator

The `SignalAggregator` now optionally includes attention model signals:

```python
# Enable attention (default: True)
agg = SignalAggregator(use_attention=True)

# Scan universe with attention signals combined with traditional strategies
results = agg.scan_universe(products, closes_dict, volumes_dict, highs_dict, lows_dict)
```

The attention signals are combined with traditional Rust strategy signals before backtest validation and unified scoring.

## Configuration

### AttentionDecisionConfig

```python
@dataclass
class AttentionDecisionConfig:
    # Input features
    input_features: int = 5          # OHLCV features per timestep
    sequence_length: int = 64        # Number of historical bars
    
    # Attention encoder
    d_model: int = 64                # Model dimension
    n_heads: int = 4                 # Number of attention heads
    n_encoder_layers: int = 2        # Number of encoder layers
    ff_dim: int = 128                # Feed-forward dimension
    dropout: float = 0.1             # Dropout rate
    
    # Decision head
    decision_hidden_dim: int = 32    # Hidden dimension for decision head
    n_decisions: int = 3             # BUY, SELL, HOLD
    
    # Inference
    confidence_threshold: float = 0.6  # Minimum confidence for action
```

### FeatureConfig

```python
@dataclass
class FeatureConfig:
    # Normalization windows
    returns_window: int = 20
    volatility_window: int = 20
    volume_window: int = 50
    momentum_window: int = 10
    
    # Feature selection
    use_returns: bool = True
    use_log_returns: bool = True
    use_volatility: bool = True
    use_volume_ratio: bool = True
    use_price_position: bool = True
    use_momentum: bool = True
    use_rsi: bool = False
    use_macd: bool = False
```

## Usage Examples

### Basic Inference

```python
from trading_system.models import create_attention_decision_model, create_feature_extractor
import torch

# Create model and feature extractor
model = create_attention_decision_model(sequence_length=64, d_model=64)
extractor = create_feature_extractor(feature_dim=5, sequence_length=64)

# Prepare market data (OHLCV arrays)
opens = [...]
highs = [...]
lows = [...]
closes = [...]
volumes = [...]

# Extract features
features, mask = extractor.extract_sequence(opens, highs, lows, closes, volumes, 64)
features = extractor.normalize_batch(features[None, ...])[0]

# Run inference
features_tensor = torch.from_numpy(features).unsqueeze(0)
mask_tensor = torch.from_numpy(mask).unsqueeze(0)

predictions = model.predict(features_tensor, mask_tensor)
print(predictions[0])
# {'decision': 'BUY', 'confidence': 0.72, 'probabilities': {'SELL': 0.1, 'HOLD': 0.18, 'BUY': 0.72}, ...}
```

### As a Strategy

```python
from trading_system.strategies import AttentionDecisionStrategy
from trading_system.strategies.attention_decision_strategy import AttentionDecisionStrategyFactory

# Create strategy instance
strategy = AttentionDecisionStrategyFactory.create_balanced()

# Generate signal
signal = strategy.generate_signal(market_state)
if signal:
    print(f"Action: {signal.action}, Confidence: {signal.confidence}")
```

### Export to ONNX

```bash
# Export model for deployment
python -m trading_system.models.export_onnx \
    --output models/attention_decision.onnx \
    --sequence-length 64 \
    --d-model 64 \
    --n-heads 4 \
    --n-layers 2
```

```python
# Or programmatically
from trading_system.models import export_model

export_model(
    output_path="models/attention_decision.onnx",
    sequence_length=64,
    d_model=64,
    n_heads=4,
    n_encoder_layers=2,
)
```

## Performance Characteristics

### Model Sizes

| Configuration | Parameters | Size (FP32) | Size (INT8) |
|---------------|------------|-------------|-------------|
| Balanced (64/4/2, seq=64) | ~45K | ~180 KB | ~45 KB |
| Fast (32/2/1, seq=32) | ~12K | ~48 KB | ~12 KB |
| Large (128/8/4, seq=128) | ~180K | ~720 KB | ~180 KB |

### Inference Latency (CPU)

| Configuration | Batch=1 | Batch=8 | Batch=32 |
|---------------|---------|---------|----------|
| Balanced | ~2-3 ms | ~5-8 ms | ~15-20 ms |
| Fast | ~1-2 ms | ~3-4 ms | ~8-10 ms |

### Inference Latency (GPU)

| Configuration | Batch=1 | Batch=8 | Batch=32 |
|---------------|---------|---------|----------|
| Balanced | ~0.5-1 ms | ~1-2 ms | ~3-5 ms |
| Fast | ~0.3-0.5 ms | ~0.5-1 ms | ~1-2 ms |

## Training

The model is designed to be trained offline on historical data with labels derived from:
- Future returns (supervised)
- Strategy ensemble signals (distillation)
- RL-based reward signals

Training pipeline (to be implemented):
1. Collect historical OHLCV data with labels
2. Train with cross-entropy + confidence calibration loss
3. Validate on walk-forward splits
4. Export best checkpoint to ONNX

## Deployment

### ONNX Runtime

The exported ONNX model can be run with ONNX Runtime:

```python
import onnxruntime as ort
import numpy as np

session = ort.InferenceSession("models/attention_decision.onnx")
input_name = session.get_inputs()[0].name

# Preprocess features in Python
features = preprocess_ohlcv(opens, highs, lows, closes, volumes)

# Run inference
logits, confidence = session.run(None, {input_name: features})
probs = softmax(logits)
decision = argmax(probs)
```

### Integration with Portfolio Optimizer

The attention model signals flow through:
1. `SignalAggregator.scan_universe()` → generates attention signals
2. Combined with traditional strategy signals
3. Backtest validated via `batch_backtest_rust()`
4. Unified score computed with confidence, conviction, trend
5. Top-N signals sent to `PortfolioOptimizer` for execution

## Future Enhancements

1. **Multi-timeframe attention**: Process multiple timeframes simultaneously
2. **Cross-asset attention**: Joint encoding of correlated assets
3. **Regime-conditioned attention**: Dynamic attention based on market regime
4. **Online learning**: Adaptive weight updates from recent performance
5. **Ensemble of attention heads**: Multiple specialized heads for different market conditions
6. **Quantization**: INT8/INT4 quantization for edge deployment
7. **Knowledge distillation**: Distill from larger teacher models

## Files

| File | Description |
|------|-------------|
| `trading_system/models/attention_decision.py` | Core model implementation |
| `trading_system/models/feature_extraction.py` | OHLCV feature extraction |
| `trading_system/models/export_onnx.py` | ONNX export script |
| `trading_system/strategies/attention_decision_strategy.py` | Strategy wrapper |
| `trading_system/core/signal_aggregator.py` | Integration with signal aggregation |
| `trading_system/strategies/registry/registry.py` | Strategy registration |