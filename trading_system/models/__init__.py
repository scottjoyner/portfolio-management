"""
Attention-based Decision Models for Trading
============================================

Tiny decision makers using attention mechanisms for market data processing.
These models are designed to be lightweight and fast for real-time inference.
"""

from trading_system.models.attention_decision import (
    AttentionDecisionModel,
    AttentionDecisionConfig,
    MarketAttentionEncoder,
    DecisionHead,
    RegimeConditionedAttentionDecisionModel,
    RegimeConditionedEncoder,
    RegimeConditionedDecisionHead,
    create_attention_decision_model,
    create_regime_conditioned_model,
    REGIME_LABELS,
    N_REGIMES,
)
from trading_system.models.feature_extraction import (
    MarketFeatureExtractor,
    FeatureConfig,
    create_feature_extractor,
)
from trading_system.models.export_onnx import (
    export_model,
    export_feature_extractor,
)

__all__ = [
    "AttentionDecisionModel",
    "AttentionDecisionConfig", 
    "MarketAttentionEncoder",
    "DecisionHead",
    "RegimeConditionedAttentionDecisionModel",
    "RegimeConditionedEncoder",
    "RegimeConditionedDecisionHead",
    "create_attention_decision_model",
    "create_regime_conditioned_model",
    "REGIME_LABELS",
    "N_REGIMES",
    "MarketFeatureExtractor",
    "FeatureConfig",
    "create_feature_extractor",
    "export_model",
    "export_feature_extractor",
]