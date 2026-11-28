"""
Attention-based Decision Model for Trading
===========================================

Lightweight neural attention model that processes market OHLCV data and outputs
trading decisions (BUY/SELL/HOLD) with confidence scores.

Architecture:
- MarketAttentionEncoder: Encodes OHLCV sequences using multi-head attention
- DecisionHead: Outputs decision probabilities and confidence

Designed for real-time inference with minimal latency.
"""

from __future__ import annotations
import math
from dataclasses import dataclass, field
from typing import Optional, List, Dict, Any, Tuple
import torch
import torch.nn as nn
import torch.nn.functional as F


# Regime definitions matching rust_core/src/regime.rs
REGIME_LABELS = [
    "strong_uptrend",
    "weak_uptrend", 
    "ranging",
    "weak_downtrend",
    "strong_downtrend",
    "high_volatility",
    "low_volatility",
    "unknown",
]
N_REGIMES = len(REGIME_LABELS)


@dataclass
class AttentionDecisionConfig:
    """Configuration for the attention decision model."""
    
    # Input features
    input_features: int = 6          # OHLCV features per timestep (returns, log_returns, volatility, volume_ratio, price_position, momentum)
    sequence_length: int = 64        # Number of historical bars to process
    
    # Attention encoder
    d_model: int = 64                # Model dimension
    n_heads: int = 4                 # Number of attention heads
    n_encoder_layers: int = 2        # Number of encoder layers
    ff_dim: int = 128                # Feed-forward dimension
    dropout: float = 0.1             # Dropout rate
    
    # Regime conditioning
    use_regime_conditioning: bool = True
    regime_embedding_dim: int = 16   # Dimension of regime embedding
    n_regimes: int = N_REGIMES       # Number of market regimes
    
    # Decision head
    decision_hidden_dim: int = 32    # Hidden dimension for decision head
    n_decisions: int = 3             # BUY, SELL, HOLD
    
    # Training
    learning_rate: float = 1e-3
    weight_decay: float = 1e-4
    
    # Inference
    confidence_threshold: float = 0.6  # Minimum confidence for action
    
    def __post_init__(self):
        assert self.d_model % self.n_heads == 0, "d_model must be divisible by n_heads"
        assert self.n_regimes == N_REGIMES, f"n_regimes must be {N_REGIMES}"


class PositionalEncoding(nn.Module):
    """Learnable positional encoding for sequence data."""
    
    def __init__(self, d_model: int, max_len: int = 512):
        super().__init__()
        self.pos_embedding = nn.Parameter(torch.randn(1, max_len, d_model) * 0.02)
        
    def forward(self, x: torch.Tensor) -> torch.Tensor:
        seq_len = x.size(1)
        return x + self.pos_embedding[:, :seq_len, :]


class MarketAttentionEncoder(nn.Module):
    """
    Encodes market OHLCV sequences using multi-head self-attention.
    
    Takes normalized OHLCV data and produces contextualized representations
    that capture temporal dependencies and patterns in market data.
    """
    
    def __init__(self, config: AttentionDecisionConfig):
        super().__init__()
        self.config = config
        
        # Input projection
        self.input_projection = nn.Linear(config.input_features, config.d_model)
        
        # Positional encoding
        self.pos_encoding = PositionalEncoding(config.d_model, config.sequence_length)
        
        # Transformer encoder layers
        encoder_layer = nn.TransformerEncoderLayer(
            d_model=config.d_model,
            nhead=config.n_heads,
            dim_feedforward=config.ff_dim,
            dropout=config.dropout,
            activation='gelu',
            batch_first=True,
            norm_first=True,  # Pre-norm for better gradient flow
        )
        self.encoder = nn.TransformerEncoder(encoder_layer, config.n_encoder_layers)
        
        # Output projection
        self.output_norm = nn.LayerNorm(config.d_model)
        
    def forward(self, x: torch.Tensor, mask: Optional[torch.Tensor] = None) -> torch.Tensor:
        """
        Forward pass through the market attention encoder.
        
        Args:
            x: Input tensor of shape (batch, sequence_length, input_features)
            mask: Optional attention mask of shape (batch, sequence_length)
            
        Returns:
            Encoded representations of shape (batch, sequence_length, d_model)
        """
        # Project input features to model dimension
        x = self.input_projection(x)
        
        # Add positional encoding
        x = self.pos_encoding(x)
        
        # Apply transformer encoder
        if mask is not None:
            # Convert mask to attention mask format (True = attend, False = mask)
            # PyTorch expects True for positions to attend to
            src_key_padding_mask = ~mask.bool() if mask.dtype == torch.bool else None
            x = self.encoder(x, src_key_padding_mask=src_key_padding_mask)
        else:
            x = self.encoder(x)
            
        # Normalize output
        x = self.output_norm(x)
        
        return x
    
    def get_last_hidden_state(self, x: torch.Tensor, mask: Optional[torch.Tensor] = None) -> torch.Tensor:
        """Get the last valid hidden state for each sequence."""
        encoded = self.forward(x, mask)
        if mask is not None:
            # Get last non-masked position
            seq_lengths = mask.sum(dim=1).long() - 1
            batch_indices = torch.arange(x.size(0), device=x.device)
            return encoded[batch_indices, seq_lengths]
        else:
            return encoded[:, -1, :]


class DecisionHead(nn.Module):
    """
    Decision head that outputs trading decisions from encoded representations.
    
    Takes the encoded market representation and outputs:
    - Decision logits (BUY, SELL, HOLD)
    - Confidence score
    """
    
    def __init__(self, config: AttentionDecisionConfig):
        super().__init__()
        self.config = config
        
        # Decision network
        self.decision_net = nn.Sequential(
            nn.Linear(config.d_model, config.decision_hidden_dim),
            nn.GELU(),
            nn.Dropout(config.dropout),
            nn.Linear(config.decision_hidden_dim, config.decision_hidden_dim),
            nn.GELU(),
            nn.Dropout(config.dropout),
            nn.Linear(config.decision_hidden_dim, config.n_decisions),
        )
        
        # Confidence head
        self.confidence_net = nn.Sequential(
            nn.Linear(config.d_model, config.decision_hidden_dim),
            nn.GELU(),
            nn.Dropout(config.dropout),
            nn.Linear(config.decision_hidden_dim, 1),
            nn.Sigmoid(),
        )
        
    def forward(self, encoded: torch.Tensor) -> Tuple[torch.Tensor, torch.Tensor]:
        """
        Forward pass through decision head.
        
        Args:
            encoded: Encoded market representation of shape (batch, d_model)
            
        Returns:
            Tuple of (decision_logits, confidence)
            - decision_logits: (batch, n_decisions) - raw logits for BUY/SELL/HOLD
            - confidence: (batch, 1) - confidence score in [0, 1]
        """
        decision_logits = self.decision_net(encoded)
        confidence = self.confidence_net(encoded)
        return decision_logits, confidence


class RegimeConditionedEncoder(nn.Module):
    """
    Regime-conditioned market attention encoder.
    
    Extends MarketAttentionEncoder with regime embeddings that condition
    the attention mechanism based on detected market regime.
    """
    
    def __init__(self, config: AttentionDecisionConfig):
        super().__init__()
        self.config = config
        
        # Input projection
        self.input_projection = nn.Linear(config.input_features, config.d_model)
        
        # Positional encoding
        self.pos_encoding = PositionalEncoding(config.d_model, config.sequence_length)
        
        # Regime embedding
        if config.use_regime_conditioning:
            self.regime_embedding = nn.Embedding(config.n_regimes, config.regime_embedding_dim)
            # Regime conditioning projection: injects regime info into model dimension
            self.regime_projection = nn.Linear(config.regime_embedding_dim, config.d_model)
        else:
            self.regime_embedding = None
            self.regime_projection = None
        
        # Transformer encoder layers
        encoder_layer = nn.TransformerEncoderLayer(
            d_model=config.d_model,
            nhead=config.n_heads,
            dim_feedforward=config.ff_dim,
            dropout=config.dropout,
            activation='gelu',
            batch_first=True,
            norm_first=True,
        )
        self.encoder = nn.TransformerEncoder(encoder_layer, config.n_encoder_layers)
        
        # Output projection
        self.output_norm = nn.LayerNorm(config.d_model)
        
    def forward(
        self, 
        x: torch.Tensor, 
        mask: Optional[torch.Tensor] = None,
        regime_ids: Optional[torch.Tensor] = None
    ) -> torch.Tensor:
        """
        Forward pass through the regime-conditioned market attention encoder.
        
        Args:
            x: Input tensor of shape (batch, sequence_length, input_features)
            mask: Optional attention mask of shape (batch, sequence_length)
            regime_ids: Optional regime indices of shape (batch,) with values in [0, n_regimes-1]
            
        Returns:
            Encoded representations of shape (batch, sequence_length, d_model)
        """
        # Project input features to model dimension
        x = self.input_projection(x)
        
        # Add positional encoding
        x = self.pos_encoding(x)
        
        # Inject regime conditioning if available
        if self.config.use_regime_conditioning and regime_ids is not None:
            # Get regime embeddings
            regime_emb = self.regime_embedding(regime_ids)  # (batch, regime_embedding_dim)
            regime_proj = self.regime_projection(regime_emb)  # (batch, d_model)
            # Add regime conditioning to each timestep
            x = x + regime_proj.unsqueeze(1)
        
        # Apply transformer encoder
        if mask is not None:
            src_key_padding_mask = ~mask.bool() if mask.dtype == torch.bool else None
            x = self.encoder(x, src_key_padding_mask=src_key_padding_mask)
        else:
            x = self.encoder(x)
            
        # Normalize output
        x = self.output_norm(x)
        
        return x
    
    def get_last_hidden_state(
        self, 
        x: torch.Tensor, 
        mask: Optional[torch.Tensor] = None,
        regime_ids: Optional[torch.Tensor] = None
    ) -> torch.Tensor:
        """Get the last valid hidden state for each sequence."""
        encoded = self.forward(x, mask, regime_ids)
        if mask is not None:
            seq_lengths = mask.sum(dim=1).long() - 1
            batch_indices = torch.arange(x.size(0), device=x.device)
            return encoded[batch_indices, seq_lengths]
        else:
            return encoded[:, -1, :]


class RegimeConditionedDecisionHead(nn.Module):
    """
    Regime-conditioned decision head.
    
    Takes encoded representation and regime information to produce
    regime-adaptive trading decisions.
    """
    
    def __init__(self, config: AttentionDecisionConfig):
        super().__init__()
        self.config = config
        
        # Base decision network (shared across regimes)
        self.decision_net = nn.Sequential(
            nn.Linear(config.d_model, config.decision_hidden_dim),
            nn.GELU(),
            nn.Dropout(config.dropout),
            nn.Linear(config.decision_hidden_dim, config.decision_hidden_dim),
            nn.GELU(),
            nn.Dropout(config.dropout),
            nn.Linear(config.decision_hidden_dim, config.n_decisions),
        )
        
        # Regime-specific decision heads (optional, for finer adaptation)
        if config.use_regime_conditioning:
            self.regime_decision_heads = nn.ModuleList([
                nn.Linear(config.d_model, config.n_decisions) 
                for _ in range(config.n_regimes)
            ])
        else:
            self.regime_decision_heads = None
        
        # Confidence head
        self.confidence_net = nn.Sequential(
            nn.Linear(config.d_model, config.decision_hidden_dim),
            nn.GELU(),
            nn.Dropout(config.dropout),
            nn.Linear(config.decision_hidden_dim, 1),
            nn.Sigmoid(),
        )
        
    def forward(
        self, 
        encoded: torch.Tensor,
        regime_ids: Optional[torch.Tensor] = None
    ) -> Tuple[torch.Tensor, torch.Tensor]:
        """
        Forward pass through regime-conditioned decision head.
        
        Args:
            encoded: Encoded market representation of shape (batch, d_model)
            regime_ids: Optional regime indices of shape (batch,)
            
        Returns:
            Tuple of (decision_logits, confidence)
            - decision_logits: (batch, n_decisions) - raw logits for BUY/SELL/HOLD
            - confidence: (batch, 1) - confidence score in [0, 1]
        """
        # Base decision logits
        decision_logits = self.decision_net(encoded)
        
        # Add regime-specific adaptation
        if self.config.use_regime_conditioning and regime_ids is not None:
            regime_adaptation = torch.zeros_like(decision_logits)
            for i, regime_id in enumerate(regime_ids):
                regime_adaptation[i] = self.regime_decision_heads[regime_id.item()](encoded[i])
            decision_logits = decision_logits + 0.3 * regime_adaptation  # Weighted blend
        
        confidence = self.confidence_net(encoded)
        return decision_logits, confidence


class AttentionDecisionModel(nn.Module):
    """
    Complete attention-based decision model for trading.
    
    Combines MarketAttentionEncoder with DecisionHead to produce
    trading decisions from raw OHLCV market data.
    
    Usage:
        model = AttentionDecisionModel(config)
        decisions, confidence = model(ohlcv_data)
        # decisions: (batch, 3) logits for BUY/SELL/HOLD
        # confidence: (batch, 1) confidence scores
    """
    
    DECISION_LABELS = ["SELL", "HOLD", "BUY"]  # Index 0, 1, 2
    
    def __init__(self, config: Optional[AttentionDecisionConfig] = None):
        super().__init__()
        self.config = config or AttentionDecisionConfig()
        
        # Encoder
        self.encoder = MarketAttentionEncoder(self.config)
        
        # Decision head
        self.decision_head = DecisionHead(self.config)
        
        # Initialize weights
        self.apply(self._init_weights)
        
    def _init_weights(self, module: nn.Module):
        """Initialize model weights."""
        if isinstance(module, nn.Linear):
            nn.init.xavier_uniform_(module.weight)
            if module.bias is not None:
                nn.init.zeros_(module.bias)
        elif isinstance(module, nn.LayerNorm):
            nn.init.ones_(module.weight)
            nn.init.zeros_(module.bias)
        elif isinstance(module, nn.Embedding):
            nn.init.normal_(module.weight, mean=0.0, std=0.02)
            
    def forward(
        self, 
        x: torch.Tensor, 
        mask: Optional[torch.Tensor] = None,
        return_attention: bool = False
    ) -> Dict[str, torch.Tensor]:
        """
        Forward pass through the complete model.
        
        Args:
            x: Input OHLCV data of shape (batch, sequence_length, input_features)
            mask: Optional mask for variable length sequences
            return_attention: Whether to return attention weights
            
        Returns:
            Dictionary containing:
            - 'logits': Decision logits (batch, n_decisions)
            - 'confidence': Confidence scores (batch, 1)
            - 'probs': Softmax probabilities (batch, n_decisions)
            - 'predictions': Predicted decision indices (batch,)
            - 'encoded': Encoded representations (batch, d_model)
        """
        # Encode market data
        encoded_seq = self.encoder(x, mask)
        
        # Get final representation (last valid timestep)
        if mask is not None:
            seq_lengths = mask.sum(dim=1).long() - 1
            batch_indices = torch.arange(x.size(0), device=x.device)
            encoded = encoded_seq[batch_indices, seq_lengths]
        else:
            encoded = encoded_seq[:, -1, :]
        
        # Generate decisions
        decision_logits, confidence = self.decision_head(encoded)
        
        # Compute probabilities
        probs = F.softmax(decision_logits, dim=-1)
        predictions = torch.argmax(probs, dim=-1)
        
        result = {
            'logits': decision_logits,
            'confidence': confidence,
            'probs': probs,
            'predictions': predictions,
            'encoded': encoded,
        }
        
        return result
    
    def predict(
        self, 
        x: torch.Tensor, 
        mask: Optional[torch.Tensor] = None
    ) -> List[Dict[str, Any]]:
        """
        Generate human-readable predictions.
        
        Args:
            x: Input OHLCV data
            mask: Optional sequence mask
            
        Returns:
            List of prediction dictionaries with decision, confidence, and probabilities
        """
        self.eval()
        with torch.no_grad():
            output = self.forward(x, mask)
            
        batch_size = x.size(0)
        predictions = []
        
        for i in range(batch_size):
            pred_idx = output['predictions'][i].item()
            conf = output['confidence'][i].item()
            probs = output['probs'][i].cpu().numpy()
            
            decision = self.DECISION_LABELS[pred_idx]
            
            # Only act if confidence exceeds threshold
            if conf < self.config.confidence_threshold:
                decision = "HOLD"
                conf = 1.0 - conf  # Invert confidence for HOLD
                
            predictions.append({
                'decision': decision,
                'confidence': conf,
                'probabilities': {
                    'SELL': float(probs[0]),
                    'HOLD': float(probs[1]),
                    'BUY': float(probs[2]),
                },
                'logits': output['logits'][i].cpu().numpy().tolist(),
            })
            
        return predictions
    
    def export_onnx(self, path: str, sample_input: torch.Tensor):
        """Export model to ONNX format for deployment."""
        self.eval()
        with torch.no_grad():
            torch.onnx.export(
                self,
                sample_input,
                path,
                export_params=True,
                opset_version=17,
                do_constant_folding=True,
                input_names=['input'],
                output_names=['logits', 'confidence'],
                dynamic_axes={
                    'input': {0: 'batch', 1: 'sequence'},
                    'logits': {0: 'batch'},
                    'confidence': {0: 'batch'},
                },
            )


class RegimeConditionedAttentionDecisionModel(nn.Module):
    """
    Regime-conditioned attention-based decision model for trading.
    
    Extends AttentionDecisionModel with regime-aware encoding and decision making.
    Uses detected market regime to condition both the encoder and decision head,
    allowing the model to adapt its behavior to different market conditions.
    
    Usage:
        model = RegimeConditionedAttentionDecisionModel(config)
        output = model(ohlcv_data, regime_ids=regime_tensor)
        # output contains logits, confidence, probs, predictions
    """
    
    DECISION_LABELS = ["SELL", "HOLD", "BUY"]  # Index 0, 1, 2
    
    def __init__(self, config: Optional[AttentionDecisionConfig] = None):
        super().__init__()
        self.config = config or AttentionDecisionConfig()
        
        # Encoder with regime conditioning
        self.encoder = RegimeConditionedEncoder(self.config)
        
        # Decision head with regime conditioning
        self.decision_head = RegimeConditionedDecisionHead(self.config)
        
        # Initialize weights
        self.apply(self._init_weights)
        
    def _init_weights(self, module: nn.Module):
        """Initialize model weights."""
        if isinstance(module, nn.Linear):
            nn.init.xavier_uniform_(module.weight)
            if module.bias is not None:
                nn.init.zeros_(module.bias)
        elif isinstance(module, nn.LayerNorm):
            nn.init.ones_(module.weight)
            nn.init.zeros_(module.bias)
        elif isinstance(module, nn.Embedding):
            nn.init.normal_(module.weight, mean=0.0, std=0.02)
            
    def forward(
        self, 
        x: torch.Tensor, 
        mask: Optional[torch.Tensor] = None,
        regime_ids: Optional[torch.Tensor] = None,
        return_attention: bool = False
    ) -> Dict[str, torch.Tensor]:
        """
        Forward pass through the regime-conditioned model.
        
        Args:
            x: Input OHLCV data of shape (batch, sequence_length, input_features)
            mask: Optional mask for variable length sequences
            regime_ids: Optional regime indices of shape (batch,) with values in [0, n_regimes-1]
            return_attention: Whether to return attention weights
            
        Returns:
            Dictionary containing:
            - 'logits': Decision logits (batch, n_decisions)
            - 'confidence': Confidence scores (batch, 1)
            - 'probs': Softmax probabilities (batch, n_decisions)
            - 'predictions': Predicted decision indices (batch,)
            - 'encoded': Encoded representations (batch, d_model)
        """
        # Encode market data with regime conditioning
        encoded_seq = self.encoder(x, mask, regime_ids)
        
        # Get final representation (last valid timestep)
        if mask is not None:
            seq_lengths = mask.sum(dim=1).long() - 1
            batch_indices = torch.arange(x.size(0), device=x.device)
            encoded = encoded_seq[batch_indices, seq_lengths]
        else:
            encoded = encoded_seq[:, -1, :]
        
        # Generate decisions with regime conditioning
        decision_logits, confidence = self.decision_head(encoded, regime_ids)
        
        # Compute probabilities
        probs = F.softmax(decision_logits, dim=-1)
        predictions = torch.argmax(probs, dim=-1)
        
        result = {
            'logits': decision_logits,
            'confidence': confidence,
            'probs': probs,
            'predictions': predictions,
            'encoded': encoded,
        }
        
        return result
    
    def predict(
        self, 
        x: torch.Tensor, 
        mask: Optional[torch.Tensor] = None,
        regime_ids: Optional[torch.Tensor] = None
    ) -> List[Dict[str, Any]]:
        """
        Generate human-readable predictions with regime conditioning.
        
        Args:
            x: Input OHLCV data
            mask: Optional sequence mask
            regime_ids: Optional regime indices
            
        Returns:
            List of prediction dictionaries with decision, confidence, and probabilities
        """
        self.eval()
        with torch.no_grad():
            output = self.forward(x, mask, regime_ids)
            
        batch_size = x.size(0)
        predictions = []
        
        for i in range(batch_size):
            pred_idx = output['predictions'][i].item()
            conf = output['confidence'][i].item()
            probs = output['probs'][i].cpu().numpy()
            
            decision = self.DECISION_LABELS[pred_idx]
            
            # Only act if confidence exceeds threshold
            if conf < self.config.confidence_threshold:
                decision = "HOLD"
                conf = 1.0 - conf  # Invert confidence for HOLD
                
            predictions.append({
                'decision': decision,
                'confidence': conf,
                'probabilities': {
                    'SELL': float(probs[0]),
                    'HOLD': float(probs[1]),
                    'BUY': float(probs[2]),
                },
                'logits': output['logits'][i].cpu().numpy().tolist(),
            })
            
        return predictions
    
    def export_onnx(self, path: str, sample_input: torch.Tensor, sample_regime: torch.Tensor):
        """Export model to ONNX format for deployment."""
        self.eval()
        with torch.no_grad():
            torch.onnx.export(
                self,
                (sample_input, sample_regime),
                path,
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


def create_attention_decision_model(
    sequence_length: int = 64,
    d_model: int = 64,
    n_heads: int = 4,
    n_encoder_layers: int = 2,
    use_regime_conditioning: bool = True,
    **kwargs
) -> AttentionDecisionModel:
    """Factory function to create an attention decision model with custom config."""
    config = AttentionDecisionConfig(
        sequence_length=sequence_length,
        d_model=d_model,
        n_heads=n_heads,
        n_encoder_layers=n_encoder_layers,
        use_regime_conditioning=use_regime_conditioning,
        **kwargs
    )
    return AttentionDecisionModel(config)


def create_regime_conditioned_model(
    sequence_length: int = 64,
    d_model: int = 64,
    n_heads: int = 4,
    n_encoder_layers: int = 2,
    **kwargs
) -> RegimeConditionedAttentionDecisionModel:
    """Factory function to create a regime-conditioned attention decision model."""
    config = AttentionDecisionConfig(
        sequence_length=sequence_length,
        d_model=d_model,
        n_heads=n_heads,
        n_encoder_layers=n_encoder_layers,
        use_regime_conditioning=True,
        **kwargs
    )
    return RegimeConditionedAttentionDecisionModel(config)