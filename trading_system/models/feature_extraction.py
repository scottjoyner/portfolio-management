"""
Market Data Feature Extraction for Attention Models
====================================================

Converts raw OHLCV data into normalized features suitable for
attention-based decision models.
"""

from __future__ import annotations
import numpy as np
from dataclasses import dataclass
from typing import List, Dict, Any, Optional, Tuple


@dataclass
class FeatureConfig:
    """Configuration for feature extraction."""
    
    # Normalization windows
    returns_window: int = 20          # Window for return normalization
    volatility_window: int = 20       # Window for volatility estimation
    volume_window: int = 50           # Window for volume normalization
    momentum_window: int = 10         # Window for momentum calculation
    
    # Feature selection
    use_returns: bool = True
    use_log_returns: bool = True
    use_volatility: bool = True
    use_volume_ratio: bool = True
    use_price_position: bool = True
    use_momentum: bool = True
    use_rsi: bool = False
    use_macd: bool = False
    
    # Technical indicator params
    rsi_period: int = 14
    macd_fast: int = 12
    macd_slow: int = 26
    macd_signal: int = 9
    
    # Output
    feature_dim: int = 5              # Base features: returns, vol, volume_ratio, price_pos, momentum


class MarketFeatureExtractor:
    """
    Extracts and normalizes features from raw OHLCV market data.
    
    Produces a fixed-dimensional feature vector per timestep that captures
    market state for attention model consumption.
    """
    
    def __init__(self, config: Optional[FeatureConfig] = None):
        self.config = config or FeatureConfig()
        self._feature_names = self._get_feature_names()
        
    def _get_feature_names(self) -> List[str]:
        """Get list of feature names in order."""
        names = []
        if self.config.use_returns:
            names.append('returns')
        if self.config.use_log_returns:
            names.append('log_returns')
        if self.config.use_volatility:
            names.append('volatility')
        if self.config.use_volume_ratio:
            names.append('volume_ratio')
        if self.config.use_price_position:
            names.append('price_position')
        if self.config.use_momentum:
            names.append('momentum')
        if self.config.use_rsi:
            names.append('rsi')
        if self.config.use_macd:
            names.extend(['macd', 'macd_signal', 'macd_hist'])
        return names
    
    @property
    def feature_names(self) -> List[str]:
        return self._feature_names
    
    @property
    def n_features(self) -> int:
        return len(self._feature_names)
    
    def extract_features(
        self,
        opens: np.ndarray,
        highs: np.ndarray,
        lows: np.ndarray,
        closes: np.ndarray,
        volumes: np.ndarray,
    ) -> np.ndarray:
        """
        Extract features from OHLCV arrays.
        
        Args:
            opens, highs, lows, closes, volumes: 1D arrays of equal length
            
        Returns:
            Feature matrix of shape (n_timesteps, n_features)
        """
        n = len(closes)
        if n < max(self.config.returns_window, self.config.volatility_window, 
                   self.config.volume_window, self.config.momentum_window) + 10:
            raise ValueError(f"Insufficient data: need at least 60 bars, got {n}")
            
        features_list = []
        
        # Pre-compute rolling statistics
        returns = np.zeros(n)
        log_returns = np.zeros(n)
        volatility = np.zeros(n)
        volume_ratio = np.zeros(n)
        price_position = np.zeros(n)
        momentum = np.zeros(n)
        
        for i in range(1, n):
            # Returns
            if closes[i-1] > 0:
                returns[i] = (closes[i] - closes[i-1]) / closes[i-1]
                log_returns[i] = np.log(closes[i] / closes[i-1])
            
            # Volatility (rolling std of returns)
            if i >= self.config.volatility_window:
                vol_window = returns[i - self.config.volatility_window:i]
                volatility[i] = np.std(vol_window) if len(vol_window) > 1 else 0
            
            # Volume ratio
            if i >= self.config.volume_window:
                avg_vol = np.mean(volumes[i - self.config.volume_window:i])
                volume_ratio[i] = volumes[i] / (avg_vol + 1e-8)
            
            # Price position within recent range
            if i >= 20:
                recent_high = np.max(highs[i-20:i+1])
                recent_low = np.min(lows[i-20:i+1])
                if recent_high > recent_low:
                    price_position[i] = (closes[i] - recent_low) / (recent_high - recent_low) - 0.5
            
            # Momentum
            if i >= self.config.momentum_window:
                if closes[i - self.config.momentum_window] > 0:
                    momentum[i] = (closes[i] - closes[i - self.config.momentum_window]) / closes[i - self.config.momentum_window]
        
        # Normalize features using rolling statistics
        for i in range(n):
            feat_vector = []
            
            if self.config.use_returns:
                # Normalize returns by rolling volatility
                if i >= self.config.returns_window and volatility[i] > 0:
                    feat_vector.append(returns[i] / (volatility[i] + 1e-8))
                else:
                    feat_vector.append(0.0)
                    
            if self.config.use_log_returns:
                if i >= self.config.returns_window and volatility[i] > 0:
                    feat_vector.append(log_returns[i] / (volatility[i] + 1e-8))
                else:
                    feat_vector.append(0.0)
                    
            if self.config.use_volatility:
                # Normalize volatility
                feat_vector.append(min(volatility[i] * 100, 5.0))  # Cap at 5%
                
            if self.config.use_volume_ratio:
                # Log volume ratio, centered at 0
                feat_vector.append(np.log(volume_ratio[i] + 1e-8))
                
            if self.config.use_price_position:
                feat_vector.append(np.clip(price_position[i], -1, 1))
                
            if self.config.use_momentum:
                feat_vector.append(np.clip(momentum[i] * 10, -1, 1))  # Scale momentum
                
            if self.config.use_rsi:
                feat_vector.append(self._compute_rsi(closes, i) / 100.0)
                
            if self.config.use_macd:
                macd_val, signal_val, hist_val = self._compute_macd(closes, i)
                feat_vector.extend([np.clip(macd_val, -1, 1), np.clip(signal_val, -1, 1), np.clip(hist_val, -1, 1)])
            
            features_list.append(feat_vector)
            
        return np.array(features_list, dtype=np.float32)
    
    def _compute_rsi(self, closes: np.ndarray, idx: int) -> float:
        """Compute RSI at given index."""
        if idx < self.config.rsi_period:
            return 50.0
            
        period = self.config.rsi_period
        deltas = np.diff(closes[idx-period:idx+1])
        gains = np.where(deltas > 0, deltas, 0)
        losses = np.where(deltas < 0, -deltas, 0)
        
        avg_gain = np.mean(gains)
        avg_loss = np.mean(losses)
        
        if avg_loss == 0:
            return 100.0
            
        rs = avg_gain / avg_loss
        return 100 - (100 / (1 + rs))
    
    def _compute_macd(self, closes: np.ndarray, idx: int) -> Tuple[float, float, float]:
        """Compute MACD at given index."""
        if idx < self.config.macd_slow:
            return 0.0, 0.0, 0.0
            
        # Simple EMA calculation
        def ema(data: np.ndarray, period: int) -> float:
            if len(data) < period:
                return data[-1]
            alpha = 2.0 / (period + 1)
            ema_val = data[0]
            for val in data[1:]:
                ema_val = alpha * val + (1 - alpha) * ema_val
            return ema_val
        
        window = closes[max(0, idx-self.config.macd_slow):idx+1]
        ema_fast = ema(window, self.config.macd_fast)
        ema_slow = ema(window, self.config.macd_slow)
        macd_line = ema_fast - ema_slow
        
        # Signal line (EMA of MACD)
        # Simplified: use a shorter window for signal
        if idx >= self.config.macd_signal:
            macd_window = closes[max(0, idx-self.config.macd_signal):idx+1]
            signal_line = ema(macd_window, self.config.macd_signal)
        else:
            signal_line = macd_line
            
        histogram = macd_line - signal_line
        
        return macd_line, signal_line, histogram
    
    def extract_sequence(
        self,
        opens: List[float],
        highs: List[float],
        lows: List[float],
        closes: List[float],
        volumes: List[float],
        sequence_length: int,
    ) -> Tuple[np.ndarray, np.ndarray]:
        """
        Extract a fixed-length sequence of features from the end of the data.
        
        Returns:
            Tuple of (features, mask) where features is (sequence_length, n_features)
            and mask is (sequence_length,) with 1 for valid positions
        """
        # Convert to numpy
        opens_np = np.array(opens, dtype=np.float32)
        highs_np = np.array(highs, dtype=np.float32)
        lows_np = np.array(lows, dtype=np.float32)
        closes_np = np.array(closes, dtype=np.float32)
        volumes_np = np.array(volumes, dtype=np.float32)
        
        n = len(closes_np)
        
        if n < 2:
            features = np.zeros((sequence_length, len(self._feature_names)), dtype=np.float32)
            mask = np.zeros(sequence_length, dtype=np.float32)
            return features, mask
        
        if n >= sequence_length:
            # Take last sequence_length bars
            start_idx = n - sequence_length
            try:
                features = self.extract_features(
                    opens_np[start_idx:], highs_np[start_idx:], lows_np[start_idx:],
                    closes_np[start_idx:], volumes_np[start_idx:]
                )
            except ValueError:
                features = np.zeros((sequence_length, len(self._feature_names)), dtype=np.float32)
            mask = np.ones(sequence_length, dtype=np.float32)
        else:
            # Pad with zeros
            try:
                features = self.extract_features(opens_np, highs_np, lows_np, closes_np, volumes_np)
            except ValueError:
                features = np.zeros((n, len(self._feature_names)), dtype=np.float32)
            pad_len = sequence_length - n
            features = np.pad(features, ((0, pad_len), (0, 0)), mode='constant')
            mask = np.concatenate([np.ones(n, dtype=np.float32), np.zeros(pad_len, dtype=np.float32)])
            
        return features, mask
    
    def normalize_batch(
        self,
        batch_features: np.ndarray,  # (batch, sequence, features)
        method: str = 'zscore'
    ) -> np.ndarray:
        """
        Normalize a batch of feature sequences.
        
        Args:
            batch_features: Feature tensor of shape (batch, sequence, features)
            method: 'zscore' or 'minmax' or 'none'
            
        Returns:
            Normalized features
        """
        if method == 'none':
            return batch_features
            
        normalized = batch_features.copy()
        
        if method == 'zscore':
            # Normalize per feature across batch and sequence
            mean = normalized.mean(axis=(0, 1), keepdims=True)
            std = normalized.std(axis=(0, 1), keepdims=True) + 1e-8
            normalized = (normalized - mean) / std
        elif method == 'minmax':
            min_val = normalized.min(axis=(0, 1), keepdims=True)
            max_val = normalized.max(axis=(0, 1), keepdims=True)
            range_val = max_val - min_val + 1e-8
            normalized = 2 * (normalized - min_val) / range_val - 1
            
        # Clip extreme values
        normalized = np.clip(normalized, -5, 5)
        
        return normalized.astype(np.float32)


def create_feature_extractor(
    feature_dim: int = 5,
    sequence_length: int = 64,
    **kwargs
) -> MarketFeatureExtractor:
    """Factory function to create a feature extractor."""
    config = FeatureConfig(feature_dim=feature_dim, **kwargs)
    return MarketFeatureExtractor(config)