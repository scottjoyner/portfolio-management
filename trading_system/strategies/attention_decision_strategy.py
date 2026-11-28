"""
Attention Decision Strategy
===========================

Wrapper that integrates the attention-based decision model as a strategy
compatible with the existing signal generation framework.
"""

from __future__ import annotations
from dataclasses import dataclass
from typing import Optional, Dict, Any, List, Tuple
import numpy as np
import torch

from trading_system.strategies.base.simple import BaseSignalStrategy, StrategyConfig, StrategyMetadata
from trading_system.strategies.base.interfaces import StrategySignal
from trading_system.models import (
    AttentionDecisionModel,
    AttentionDecisionConfig,
    RegimeConditionedAttentionDecisionModel,
    MarketFeatureExtractor,
    FeatureConfig,
    create_attention_decision_model,
    create_regime_conditioned_model,
    create_feature_extractor,
    REGIME_LABELS,
)


@dataclass
class AttentionDecisionStrategyConfig:
    """Configuration for the attention decision strategy."""
    
    # Model config
    sequence_length: int = 64
    d_model: int = 64
    n_heads: int = 4
    n_encoder_layers: int = 2
    confidence_threshold: float = 0.6
    
    # Feature config
    feature_dim: int = 5
    use_log_returns: bool = True
    use_volatility: bool = True
    use_volume_ratio: bool = True
    use_price_position: bool = True
    use_momentum: bool = True
    
    # Inference
    device: str = "cpu"  # or "cuda"
    
    # Model path (for loading pre-trained)
    model_path: Optional[str] = None


class AttentionDecisionStrategy(BaseSignalStrategy):
    """
    Attention-based decision strategy for trading.
    
    Uses a lightweight transformer encoder to process market OHLCV data
    and generate BUY/SELL/HOLD decisions with confidence scores.
    
    This strategy integrates with the existing signal generation framework
    and can be used alongside traditional technical strategies.
    """
    
    def __init__(
        self, 
        config: Optional[AttentionDecisionStrategyConfig] = None,
        strategy_id: str = "attention_decision",
    ):
        strategy_config = config or AttentionDecisionStrategyConfig()
        
        super().__init__(
            metadata=StrategyMetadata(
                strategy_id=strategy_id,
                strategy_type="ml_attention",
                data_requirements=["product_id", "opens", "closes", "highs", "lows", "volumes", "warmup_complete"],
                risk_mode_hint="NORMAL",
                capital_bucket="ACTIVE_TRADING",
                live_supported=False,
                paper_mode=True,
                replay_supported=True,
                backtest_supported=True,
            ),
            config=StrategyConfig(
                threshold=0.5,  # Will be overridden by model confidence
                cooldown_seconds=60,
                warmup_period=strategy_config.sequence_length + 10,
            ),
        )
        
        self.strategy_config = strategy_config
        
        # Initialize model
        self.model = self._init_model()
        self.feature_extractor = self._init_feature_extractor()
        
        # Set device
        self.device = torch.device(strategy_config.device)
        self.model.to(self.device)
        self.model.eval()
        
    def _init_model(self) -> AttentionDecisionModel:
        """Initialize the attention decision model."""
        model_config = AttentionDecisionConfig(
            sequence_length=self.strategy_config.sequence_length,
            d_model=self.strategy_config.d_model,
            n_heads=self.strategy_config.n_heads,
            n_encoder_layers=self.strategy_config.n_encoder_layers,
            confidence_threshold=self.strategy_config.confidence_threshold,
        )
        
        model = AttentionDecisionModel(model_config)
        
        # Load pre-trained weights if provided
        if self.strategy_config.model_path:
            try:
                state_dict = torch.load(
                    self.strategy_config.model_path, 
                    map_location=self.device,
                    weights_only=True
                )
                model.load_state_dict(state_dict)
                print(f"Loaded pre-trained attention model from {self.strategy_config.model_path}")
            except Exception as e:
                print(f"Warning: Could not load model weights: {e}")
                
        return model
    
    def _init_feature_extractor(self) -> MarketFeatureExtractor:
        """Initialize the feature extractor."""
        feature_config = FeatureConfig(
            feature_dim=self.strategy_config.feature_dim,
            use_log_returns=self.strategy_config.use_log_returns,
            use_volatility=self.strategy_config.use_volatility,
            use_volume_ratio=self.strategy_config.use_volume_ratio,
            use_price_position=self.strategy_config.use_price_position,
            use_momentum=self.strategy_config.use_momentum,
        )
        return MarketFeatureExtractor(feature_config)
    
    def generate_signal(self, market_state: Dict[str, Any]) -> Optional[StrategySignal]:
        """
        Generate trading signal using the attention model.
        
        Args:
            market_state: Dictionary containing OHLCV data
            
        Returns:
            StrategySignal or None if no signal
        """
        # Check if disabled or in cooldown
        disabled, _ = self.is_disabled(market_state)
        if disabled:
            return None
            
        if self.in_cooldown():
            return None
        
        # Extract OHLCV data
        opens = market_state.get("opens", [])
        highs = market_state.get("highs", [])
        lows = market_state.get("lows", [])
        closes = market_state.get("closes", [])
        volumes = market_state.get("volumes", [])
        
        if not all([opens, highs, lows, closes, volumes]):
            return None
            
        if len(closes) < self.config.warmup_period:
            return None
        
        # Extract features
        try:
            features, mask = self.feature_extractor.extract_sequence(
                opens, highs, lows, closes, volumes,
                self.strategy_config.sequence_length
            )
            
            # Normalize
            features = self.feature_extractor.normalize_batch(features[None, ...])[0]
            
            # Convert to tensor
            features_tensor = torch.from_numpy(features).unsqueeze(0).to(self.device)
            mask_tensor = torch.from_numpy(mask).unsqueeze(0).to(self.device)
            
            # Inference
            with torch.no_grad():
                predictions = self.model.predict(features_tensor, mask_tensor)
                
            pred = predictions[0]
            
            # Only generate signal if confidence is high enough
            if pred['confidence'] < self.strategy_config.confidence_threshold:
                return None
                
            action = pred['decision']
            if action == "HOLD":
                return None
                
            # Map confidence to 0-1 range
            confidence = pred['confidence']
            
            # Create signal
            self._last_emit_ts = __import__("time").monotonic()
            
            return StrategySignal(
                strategy_id=self.strategy_id,
                product_id=str(market_state.get("product_id", "UNKNOWN")),
                score=confidence if action == "BUY" else -confidence,
                reason=f"attention_model_{action.lower()}_conf{confidence:.2f}",
                confidence=confidence,
                warmup_passed=bool(market_state.get("warmup_complete", True)),
                tags=[self.metadata_model.strategy_type, self.metadata_model.status],
                features={
                    'probabilities': pred['probabilities'],
                    'logits': pred['logits'],
                },
            )
            
        except Exception as e:
            # Log error but don't crash
            import logging
            logging.getLogger(__name__).debug(f"Attention model inference failed: {e}")
            return None
    
    def warmup(self, market_state: Dict[str, Any]) -> bool:
        """
        Warm up the strategy with historical data.
        
        Args:
            market_state: Market state with historical OHLCV
            
        Returns:
            True if warmup successful
        """
        # The model doesn't require traditional warmup like indicator-based strategies
        # Just ensure we have enough data
        closes = market_state.get("closes", [])
        return len(closes) >= self.config.warmup_period


@dataclass
class RegimeAwareAttentionStrategyConfig(AttentionDecisionStrategyConfig):
    """Extended configuration for regime-aware attention strategy."""
    
    # Regime detection
    use_rust_regime: bool = True  # Use Rust regime detector if available
    fallback_regime: str = "unknown"  # Fallback if regime detection fails
    
    # Regime-specific confidence thresholds
    regime_confidence_thresholds: Optional[Dict[str, float]] = None


class RegimeAwareAttentionStrategy(BaseSignalStrategy):
    """
    Regime-aware attention decision strategy.
    
    Uses the regime-conditioned attention model with automatic regime detection
    via the Rust regime detector. Adapts behavior based on detected market regime.
    """
    
    def __init__(
        self, 
        config: Optional[RegimeAwareAttentionStrategyConfig] = None,
        strategy_id: str = "regime_aware_attention",
    ):
        strategy_config = config or RegimeAwareAttentionStrategyConfig()
        
        super().__init__(
            metadata=StrategyMetadata(
                strategy_id=strategy_id,
                strategy_type="ml_attention_regime_aware",
                data_requirements=["product_id", "opens", "closes", "highs", "lows", "volumes", "warmup_complete"],
                risk_mode_hint="NORMAL",
                capital_bucket="ACTIVE_TRADING",
                live_supported=False,
                paper_mode=True,
                replay_supported=True,
                backtest_supported=True,
            ),
            config=StrategyConfig(
                threshold=0.5,
                cooldown_seconds=60,
                warmup_period=strategy_config.sequence_length + 10,
            ),
        )
        
        self.strategy_config = strategy_config
        
        # Initialize regime-conditioned model
        self.model = self._init_model()
        self.feature_extractor = self._init_feature_extractor()
        
        # Set device
        self.device = torch.device(strategy_config.device)
        self.model.to(self.device)
        self.model.eval()
        
    def _init_model(self) -> RegimeConditionedAttentionDecisionModel:
        """Initialize the regime-conditioned attention decision model."""
        model_config = AttentionDecisionConfig(
            sequence_length=self.strategy_config.sequence_length,
            d_model=self.strategy_config.d_model,
            n_heads=self.strategy_config.n_heads,
            n_encoder_layers=self.strategy_config.n_encoder_layers,
            confidence_threshold=self.strategy_config.confidence_threshold,
            use_regime_conditioning=True,
        )
        
        model = RegimeConditionedAttentionDecisionModel(model_config)
        
        # Load pre-trained weights if provided
        if self.strategy_config.model_path:
            try:
                state_dict = torch.load(
                    self.strategy_config.model_path, 
                    map_location=self.device,
                    weights_only=True
                )
                model.load_state_dict(state_dict)
                print(f"Loaded pre-trained regime-aware attention model from {self.strategy_config.model_path}")
            except Exception as e:
                print(f"Warning: Could not load model weights: {e}")
                
        return model
    
    def _init_feature_extractor(self) -> MarketFeatureExtractor:
        """Initialize the feature extractor."""
        feature_config = FeatureConfig(
            feature_dim=self.strategy_config.feature_dim,
            use_log_returns=self.strategy_config.use_log_returns,
            use_volatility=self.strategy_config.use_volatility,
            use_volume_ratio=self.strategy_config.use_volume_ratio,
            use_price_position=self.strategy_config.use_price_position,
            use_momentum=self.strategy_config.use_momentum,
        )
        return MarketFeatureExtractor(feature_config)
    
    def _detect_regime(self, market_state: Dict[str, Any]) -> int:
        """
        Detect market regime using Rust detector if available.
        
        Returns:
            Regime index (0-7) matching REGIME_LABELS
        """
        if not self.strategy_config.use_rust_regime:
            return 7  # unknown
            
        try:
            import rust_core as rc
            
            closes = market_state.get("closes", [])
            highs = market_state.get("highs", [])
            lows = market_state.get("lows", [])
            volumes = market_state.get("volumes", [])
            
            if len(closes) < 50:
                return 7  # unknown
                
            regime_str, _, _, _, _ = rc.detect_regime_py(
                closes, highs, lows, volumes, None, None
            )
            
            regime_map = {
                "strong_uptrend": 0,
                "weak_uptrend": 1,
                "ranging": 2,
                "weak_downtrend": 3,
                "strong_downtrend": 4,
                "high_volatility": 5,
                "low_volatility": 6,
                "unknown": 7,
            }
            return regime_map.get(regime_str, 7)
        except Exception:
            return 7  # unknown on failure
    
    def generate_signal(self, market_state: Dict[str, Any]) -> Optional[StrategySignal]:
        """
        Generate trading signal using the regime-conditioned attention model.
        """
        # Check if disabled or in cooldown
        disabled, _ = self.is_disabled(market_state)
        if disabled:
            return None
            
        if self.in_cooldown():
            return None
        
        # Extract OHLCV data
        opens = market_state.get("opens", [])
        highs = market_state.get("highs", [])
        lows = market_state.get("lows", [])
        closes = market_state.get("closes", [])
        volumes = market_state.get("volumes", [])
        
        if not all([opens, highs, lows, closes, volumes]):
            return None
            
        if len(closes) < self.config.warmup_period:
            return None
        
        # Detect regime
        regime_idx = self._detect_regime(market_state)
        
        # Get regime-specific confidence threshold
        confidence_threshold = self.strategy_config.confidence_threshold
        if self.strategy_config.regime_confidence_thresholds:
            regime_name = REGIME_LABELS[regime_idx] if regime_idx < len(REGIME_LABELS) else "unknown"
            if regime_name in self.strategy_config.regime_confidence_thresholds:
                confidence_threshold = self.strategy_config.regime_confidence_thresholds[regime_name]
        
        # Extract features
        try:
            features, mask = self.feature_extractor.extract_sequence(
                opens, highs, lows, closes, volumes,
                self.strategy_config.sequence_length
            )
            
            # Normalize
            features = self.feature_extractor.normalize_batch(features[None, ...])[0]
            
            # Convert to tensor
            features_tensor = torch.from_numpy(features).unsqueeze(0).to(self.device)
            mask_tensor = torch.from_numpy(mask).unsqueeze(0).to(self.device)
            regime_tensor = torch.tensor([regime_idx], dtype=torch.long).to(self.device)
            
            # Inference with regime conditioning
            with torch.no_grad():
                predictions = self.model.predict(features_tensor, mask_tensor, regime_tensor)
                
            pred = predictions[0]
            
            # Only generate signal if confidence is high enough
            if pred['confidence'] < confidence_threshold:
                return None
                
            action = pred['decision']
            if action == "HOLD":
                return None
                
            confidence = pred['confidence']
            
            # Create signal
            self._last_emit_ts = __import__("time").monotonic()
            
            return StrategySignal(
                strategy_id=self.strategy_id,
                product_id=str(market_state.get("product_id", "UNKNOWN")),
                score=confidence if action == "BUY" else -confidence,
                reason=f"regime_aware_{REGIME_LABELS[regime_idx]}_{action.lower()}_conf{confidence:.2f}",
                confidence=confidence,
                warmup_passed=bool(market_state.get("warmup_complete", True)),
                tags=[self.metadata_model.strategy_type, self.metadata_model.status],
                features={
                    'regime': REGIME_LABELS[regime_idx] if regime_idx < len(REGIME_LABELS) else "unknown",
                    'regime_idx': regime_idx,
                    'probabilities': pred['probabilities'],
                    'logits': pred['logits'],
                },
            )
            
        except Exception as e:
            # Log error but don't crash
            import logging
            logging.getLogger(__name__).debug(f"Regime-aware attention model inference failed: {e}")
            return None
    
    def warmup(self, market_state: Dict[str, Any]) -> bool:
        """Warm up the strategy with historical data."""
        closes = market_state.get("closes", [])
        return len(closes) >= self.config.warmup_period


class AttentionDecisionStrategyFactory:
    """Factory for creating attention decision strategies with different configs."""
    
    @staticmethod
    def create_conservative() -> AttentionDecisionStrategy:
        """Create a conservative attention strategy (higher confidence threshold)."""
        return AttentionDecisionStrategy(
            config=AttentionDecisionStrategyConfig(
                confidence_threshold=0.75,
                sequence_length=64,
                d_model=64,
            ),
            strategy_id="attention_decision_conservative"
        )
    
    @staticmethod
    def create_aggressive() -> AttentionDecisionStrategy:
        """Create an aggressive attention strategy (lower confidence threshold)."""
        return AttentionDecisionStrategy(
            config=AttentionDecisionStrategyConfig(
                confidence_threshold=0.5,
                sequence_length=64,
                d_model=64,
            ),
            strategy_id="attention_decision_aggressive"
        )
    
    @staticmethod
    def create_balanced() -> AttentionDecisionStrategy:
        """Create a balanced attention strategy."""
        return AttentionDecisionStrategy(
            config=AttentionDecisionStrategyConfig(
                confidence_threshold=0.6,
                sequence_length=64,
                d_model=64,
            ),
            strategy_id="attention_decision_balanced"
        )
    
    @staticmethod
    def create_fast() -> AttentionDecisionStrategy:
        """Create a fast attention strategy (smaller model, shorter sequence)."""
        return AttentionDecisionStrategy(
            config=AttentionDecisionStrategyConfig(
                confidence_threshold=0.55,
                sequence_length=32,
                d_model=32,
                n_heads=2,
                n_encoder_layers=1,
            ),
            strategy_id="attention_decision_fast"
        )
    
    @staticmethod
    def create_regime_aware_balanced() -> RegimeAwareAttentionStrategy:
        """Create a balanced regime-aware attention strategy."""
        return RegimeAwareAttentionStrategy(
            config=RegimeAwareAttentionStrategyConfig(
                confidence_threshold=0.6,
                sequence_length=64,
                d_model=64,
                regime_confidence_thresholds={
                    "strong_uptrend": 0.55,
                    "weak_uptrend": 0.6,
                    "ranging": 0.65,
                    "weak_downtrend": 0.6,
                    "strong_downtrend": 0.55,
                    "high_volatility": 0.7,
                    "low_volatility": 0.5,
                    "unknown": 0.65,
                },
            ),
            strategy_id="regime_aware_attention_balanced"
        )
    
    @staticmethod
    def create_regime_aware_conservative() -> RegimeAwareAttentionStrategy:
        """Create a conservative regime-aware attention strategy."""
        return RegimeAwareAttentionStrategy(
            config=RegimeAwareAttentionStrategyConfig(
                confidence_threshold=0.75,
                sequence_length=64,
                d_model=64,
                regime_confidence_thresholds={
                    "strong_uptrend": 0.7,
                    "weak_uptrend": 0.75,
                    "ranging": 0.8,
                    "weak_downtrend": 0.75,
                    "strong_downtrend": 0.7,
                    "high_volatility": 0.85,
                    "low_volatility": 0.65,
                    "unknown": 0.8,
                },
            ),
            strategy_id="regime_aware_attention_conservative"
        )
    
    @staticmethod
    def create_regime_aware_aggressive() -> RegimeAwareAttentionStrategy:
        """Create an aggressive regime-aware attention strategy."""
        return RegimeAwareAttentionStrategy(
            config=RegimeAwareAttentionStrategyConfig(
                confidence_threshold=0.5,
                sequence_length=64,
                d_model=64,
                regime_confidence_thresholds={
                    "strong_uptrend": 0.45,
                    "weak_uptrend": 0.5,
                    "ranging": 0.55,
                    "weak_downtrend": 0.5,
                    "strong_downtrend": 0.45,
                    "high_volatility": 0.6,
                    "low_volatility": 0.4,
                    "unknown": 0.55,
                },
            ),
            strategy_id="regime_aware_attention_aggressive"
        )
    
    @staticmethod
    def create_regime_aware_fast() -> RegimeAwareAttentionStrategy:
        """Create a fast regime-aware attention strategy."""
        return RegimeAwareAttentionStrategy(
            config=RegimeAwareAttentionStrategyConfig(
                confidence_threshold=0.55,
                sequence_length=32,
                d_model=32,
                n_heads=2,
                n_encoder_layers=1,
            ),
            strategy_id="regime_aware_attention_fast"
        )


def register_attention_strategies():
    """Register attention strategies with the global strategy registry."""
    from trading_system.strategies.registry.registry import register_strategy
    
    # Base attention strategies
    register_strategy("attention_decision", AttentionDecisionStrategyFactory.create_balanced)
    register_strategy("attention_decision_conservative", AttentionDecisionStrategyFactory.create_conservative)
    register_strategy("attention_decision_aggressive", AttentionDecisionStrategyFactory.create_aggressive)
    register_strategy("attention_decision_fast", AttentionDecisionStrategyFactory.create_fast)
    
    # Regime-aware attention strategies
    register_strategy("regime_aware_attention", AttentionDecisionStrategyFactory.create_regime_aware_balanced)
    register_strategy("regime_aware_attention_balanced", AttentionDecisionStrategyFactory.create_regime_aware_balanced)
    register_strategy("regime_aware_attention_conservative", AttentionDecisionStrategyFactory.create_regime_aware_conservative)
    register_strategy("regime_aware_attention_aggressive", AttentionDecisionStrategyFactory.create_regime_aware_aggressive)
    register_strategy("regime_aware_attention_fast", AttentionDecisionStrategyFactory.create_regime_aware_fast)


__all__ = [
    "AttentionDecisionStrategy",
    "AttentionDecisionStrategyConfig",
    "RegimeAwareAttentionStrategy",
    "RegimeAwareAttentionStrategyConfig",
    "AttentionDecisionStrategyFactory",
    "register_attention_strategies",
]