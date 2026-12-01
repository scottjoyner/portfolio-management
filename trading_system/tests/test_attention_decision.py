"""
Tests for Attention Decision Models
====================================

Unit tests for the attention-based decision models and feature extraction.
"""

from __future__ import annotations
import numpy as np
import pytest

try:
    import torch
    import torch.nn  # noqa: F401 - verify the real package, not a test stub
except ImportError:
    pytest.skip("attention models require PyTorch", allow_module_level=True)

from trading_system.models import (
    AttentionDecisionModel,
    AttentionDecisionConfig,
    MarketAttentionEncoder,
    DecisionHead,
    MarketFeatureExtractor,
    FeatureConfig,
    create_attention_decision_model,
    create_feature_extractor,
)


class TestAttentionDecisionConfig:
    """Tests for AttentionDecisionConfig."""
    
    def test_default_config(self):
        config = AttentionDecisionConfig()
        assert config.input_features == 6
        assert config.sequence_length == 64
        assert config.d_model == 64
        assert config.n_heads == 4
        assert config.n_encoder_layers == 2
        assert config.confidence_threshold == 0.6
    
    def test_custom_config(self):
        config = AttentionDecisionConfig(
            sequence_length=32,
            d_model=32,
            n_heads=2,
            n_encoder_layers=1,
            confidence_threshold=0.55,
        )
        assert config.sequence_length == 32
        assert config.d_model == 32
        assert config.n_heads == 2
        assert config.n_encoder_layers == 1
        assert config.confidence_threshold == 0.55
    
    def test_invalid_heads(self):
        with pytest.raises(AssertionError):
            AttentionDecisionConfig(d_model=64, n_heads=5)  # Not divisible


class TestMarketFeatureExtractor:
    """Tests for MarketFeatureExtractor."""
    
    def setup_method(self):
        self.extractor = create_feature_extractor(feature_dim=6, sequence_length=64)
    
    def test_feature_names(self):
        names = self.extractor.feature_names
        assert 'returns' in names
        assert 'log_returns' in names
        assert 'volatility' in names
        assert 'volume_ratio' in names
        assert 'price_position' in names
        assert 'momentum' in names
        # Both returns and log_returns are enabled by default = 6 features
        assert len(names) == 6
    
    def test_extract_features_sufficient_data(self):
        n = 100
        opens = np.random.uniform(100, 101, n).astype(np.float32)
        highs = opens + np.random.uniform(0, 1, n).astype(np.float32)
        lows = opens - np.random.uniform(0, 1, n).astype(np.float32)
        closes = np.random.uniform(100, 101, n).astype(np.float32)
        volumes = np.random.uniform(1000, 2000, n).astype(np.float32)
        
        features = self.extractor.extract_features(opens, highs, lows, closes, volumes)
        
        assert features.shape == (n, 6)
        assert not np.any(np.isnan(features))
        assert not np.any(np.isinf(features))
    
    def test_extract_features_insufficient_data(self):
        n = 50  # Less than required windows (need 60+10)
        opens = np.random.uniform(100, 101, n).astype(np.float32)
        highs = opens + np.random.uniform(0, 1, n).astype(np.float32)
        lows = opens - np.random.uniform(0, 1, n).astype(np.float32)
        closes = np.random.uniform(100, 101, n).astype(np.float32)
        volumes = np.random.uniform(1000, 2000, n).astype(np.float32)
        
        with pytest.raises(ValueError, match="Insufficient data"):
            self.extractor.extract_features(opens, highs, lows, closes, volumes)
    
    def test_extract_sequence_sufficient(self):
        n = 100
        opens = np.random.uniform(100, 101, n).tolist()
        highs = (np.array(opens) + np.random.uniform(0, 1, n)).tolist()
        lows = (np.array(opens) - np.random.uniform(0, 1, n)).tolist()
        closes = np.random.uniform(100, 101, n).tolist()
        volumes = np.random.uniform(1000, 2000, n).tolist()
        
        features, mask = self.extractor.extract_sequence(
            opens, highs, lows, closes, volumes, 64
        )
        
        assert features.shape == (64, 6)
        assert mask.shape == (64,)
        assert np.all(mask == 1.0)
    
    def test_extract_sequence_insufficient_pads(self):
        # Use sequence_length > min_required (70) but n < sequence_length
        n = 80
        sequence_length = 100
        opens = np.random.uniform(100, 101, n).tolist()
        highs = (np.array(opens) + np.random.uniform(0, 1, n)).tolist()
        lows = (np.array(opens) - np.random.uniform(0, 1, n)).tolist()
        closes = np.random.uniform(100, 101, n).tolist()
        volumes = np.random.uniform(1000, 2000, n).tolist()
        
        features, mask = self.extractor.extract_sequence(
            opens, highs, lows, closes, volumes, sequence_length
        )
        
        assert features.shape == (sequence_length, 6)
        assert mask.shape == (sequence_length,)
        assert np.sum(mask) == n
        assert np.all(mask[:n] == 1.0)
        assert np.all(mask[n:] == 0.0)
    
    def test_normalize_batch_zscore(self):
        batch = np.random.randn(4, 64, 6).astype(np.float32)
        normalized = self.extractor.normalize_batch(batch, method='zscore')
        
        assert normalized.shape == (4, 64, 6)
        # Check roughly zero mean and unit variance per feature
        means = normalized.mean(axis=(0, 1))
        stds = normalized.std(axis=(0, 1))
        assert np.allclose(means, 0, atol=0.1)
        assert np.allclose(stds, 1, atol=0.1)
    
    def test_normalize_batch_minmax(self):
        batch = np.random.rand(4, 64, 6).astype(np.float32)
        normalized = self.extractor.normalize_batch(batch, method='minmax')
        
        assert normalized.shape == (4, 64, 6)
        assert np.all(normalized >= -1.0)
        assert np.all(normalized <= 1.0)
    
    def test_normalize_batch_none(self):
        batch = np.random.randn(4, 64, 6).astype(np.float32)
        normalized = self.extractor.normalize_batch(batch, method='none')
        
        assert np.allclose(normalized, batch)


class TestMarketAttentionEncoder:
    """Tests for MarketAttentionEncoder."""
    
    def setup_method(self):
        self.config = AttentionDecisionConfig(
            sequence_length=64,
            d_model=32,
            n_heads=2,
            n_encoder_layers=1,
        )
        self.encoder = MarketAttentionEncoder(self.config)
    
    def test_forward_pass(self):
        batch_size = 2
        seq_len = 32
        x = torch.randn(batch_size, seq_len, 6)
        
        output = self.encoder(x)
        
        assert output.shape == (batch_size, seq_len, 32)
    
    def test_forward_with_mask(self):
        batch_size = 2
        seq_len = 32
        x = torch.randn(batch_size, seq_len, 6)
        mask = torch.ones(batch_size, seq_len)
        mask[:, 20:] = 0  # Mask last 12 positions
        
        output = self.encoder(x, mask)
        
        assert output.shape == (batch_size, seq_len, 32)
    
    def test_get_last_hidden_state(self):
        batch_size = 2
        seq_len = 32
        x = torch.randn(batch_size, seq_len, 6)
        
        last_state = self.encoder.get_last_hidden_state(x)
        
        assert last_state.shape == (batch_size, 32)
    
    def test_get_last_hidden_state_with_mask(self):
        batch_size = 2
        seq_len = 32
        x = torch.randn(batch_size, seq_len, 6)
        mask = torch.ones(batch_size, seq_len)
        mask[0, 20:] = 0
        mask[1, 15:] = 0
        
        last_state = self.encoder.get_last_hidden_state(x, mask)
        
        assert last_state.shape == (batch_size, 32)
        # First sample: last valid is index 19
        # Second sample: last valid is index 14


class TestDecisionHead:
    """Tests for DecisionHead."""
    
    def setup_method(self):
        self.config = AttentionDecisionConfig(
            d_model=32,
            decision_hidden_dim=16,
        )
        self.head = DecisionHead(self.config)
    
    def test_forward(self):
        batch_size = 4
        encoded = torch.randn(batch_size, 32)
        
        logits, confidence = self.head(encoded)
        
        assert logits.shape == (batch_size, 3)
        assert confidence.shape == (batch_size, 1)
        assert torch.all(confidence >= 0) and torch.all(confidence <= 1)


class TestAttentionDecisionModel:
    """Tests for AttentionDecisionModel."""
    
    def setup_method(self):
        self.config = AttentionDecisionConfig(
            sequence_length=64,
            d_model=32,
            n_heads=2,
            n_encoder_layers=1,
            confidence_threshold=0.6,
        )
        self.model = AttentionDecisionModel(self.config)
        self.model.eval()
    
    def test_forward(self):
        batch_size = 2
        seq_len = 32
        x = torch.randn(batch_size, seq_len, 6)
        
        output = self.model(x)
        
        assert 'logits' in output
        assert 'confidence' in output
        assert 'probs' in output
        assert 'predictions' in output
        assert 'encoded' in output
        
        assert output['logits'].shape == (batch_size, 3)
        assert output['confidence'].shape == (batch_size, 1)
        assert output['probs'].shape == (batch_size, 3)
        assert output['predictions'].shape == (batch_size,)
        assert output['encoded'].shape == (batch_size, 32)
        
        # Check probabilities sum to 1
        assert torch.allclose(output['probs'].sum(dim=-1), torch.ones(batch_size))
        
        # Check predictions are valid indices
        assert torch.all(output['predictions'] >= 0)
        assert torch.all(output['predictions'] < 3)
    
    def test_forward_with_mask(self):
        batch_size = 2
        seq_len = 32
        x = torch.randn(batch_size, seq_len, 6)
        mask = torch.ones(batch_size, seq_len)
        mask[:, 20:] = 0
        
        output = self.model(x, mask)
        
        assert output['logits'].shape == (batch_size, 3)
    
    def test_predict(self):
        batch_size = 2
        seq_len = 32
        x = torch.randn(batch_size, seq_len, 6)
        
        predictions = self.model.predict(x)
        
        assert len(predictions) == batch_size
        for pred in predictions:
            assert 'decision' in pred
            assert 'confidence' in pred
            assert 'probabilities' in pred
            assert 'logits' in pred
            
            assert pred['decision'] in ['SELL', 'HOLD', 'BUY']
            assert 0 <= pred['confidence'] <= 1
            assert set(pred['probabilities'].keys()) == {'SELL', 'HOLD', 'BUY'}
            probs_sum = sum(pred['probabilities'].values())
            assert abs(probs_sum - 1.0) < 1e-4
    
    def test_decision_labels(self):
        assert AttentionDecisionModel.DECISION_LABELS == ["SELL", "HOLD", "BUY"]


class TestAttentionDecisionStrategy:
    """Tests for AttentionDecisionStrategy (requires strategy framework)."""
    
    def test_strategy_creation(self):
        from trading_system.strategies.attention_decision_strategy import (
            AttentionDecisionStrategy,
            AttentionDecisionStrategyConfig,
            AttentionDecisionStrategyFactory,
        )
        
        # Test factory methods
        balanced = AttentionDecisionStrategyFactory.create_balanced()
        conservative = AttentionDecisionStrategyFactory.create_conservative()
        aggressive = AttentionDecisionStrategyFactory.create_aggressive()
        fast = AttentionDecisionStrategyFactory.create_fast()
        
        assert balanced.strategy_id == "attention_decision_balanced"
        assert conservative.strategy_id == "attention_decision_conservative"
        assert aggressive.strategy_id == "attention_decision_aggressive"
        assert fast.strategy_id == "attention_decision_fast"
        
        # Test custom config
        custom = AttentionDecisionStrategy(
            config=AttentionDecisionStrategyConfig(confidence_threshold=0.7),
            strategy_id="custom_attention"
        )
        assert custom.strategy_id == "custom_attention"


class TestFactoryFunctions:
    """Tests for factory functions."""
    
    def test_create_attention_decision_model(self):
        model = create_attention_decision_model(
            sequence_length=32,
            d_model=32,
            n_heads=2,
            n_encoder_layers=1,
        )
        assert isinstance(model, AttentionDecisionModel)
        assert model.config.sequence_length == 32
        assert model.config.d_model == 32
    
    def test_create_feature_extractor(self):
        extractor = create_feature_extractor(
            feature_dim=6,
            sequence_length=64,
        )
        assert isinstance(extractor, MarketFeatureExtractor)
        assert extractor.config.feature_dim == 6


class TestIntegration:
    """Integration tests for the full pipeline."""
    
    def test_full_pipeline(self):
        """Test the complete pipeline from OHLCV to decision."""
        # Create components
        model = create_attention_decision_model(sequence_length=64, d_model=32)
        extractor = create_feature_extractor(feature_dim=6, sequence_length=64)
        
        model.eval()
        
        # Generate synthetic trending market data
        n = 120  # Need enough data for feature extraction (min 70)
        trend = np.linspace(100, 110, n)  # Uptrend
        noise = np.random.normal(0, 0.5, n)
        closes = trend + noise
        opens = np.roll(closes, 1)
        opens[0] = closes[0]
        highs = closes + np.abs(np.random.normal(0, 0.3, n))
        lows = closes - np.abs(np.random.normal(0, 0.3, n))
        volumes = np.random.uniform(1000, 2000, n)
        
        # Extract features
        features, mask = extractor.extract_sequence(
            opens.tolist(), highs.tolist(), lows.tolist(),
            closes.tolist(), volumes.tolist(), 64
        )
        features = extractor.normalize_batch(features[None, ...])[0]
        
        # Run inference
        features_tensor = torch.from_numpy(features).unsqueeze(0)
        mask_tensor = torch.from_numpy(mask).unsqueeze(0)
        
        with torch.no_grad():
            predictions = model.predict(features_tensor, mask_tensor)
        
        pred = predictions[0]
        assert pred['decision'] in ['SELL', 'HOLD', 'BUY']
        assert 0 <= pred['confidence'] <= 1


if __name__ == "__main__":
    pytest.main([__file__, "-v"])