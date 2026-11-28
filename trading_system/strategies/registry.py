"""
Strategy Registry Module

Provides persistent storage, versioning, and lifecycle management for trading strategies.

Features:
- YAML/JSON strategy definition loading
- Version control with changelog tracking
- Strategy validation (syntax, parameters, dependencies)
- Hot-reload capability for development
- Benchmark comparison metrics

Usage Example:
```python
from trading_strategies import load_registered_strategy

# Load by key name
strategy = load_registered_strategy("ema_crossover")

# Execute and record results
results = strategy.execute(
    data=ohlcv_data,
    parameters={"fast_period": 9, "slow_period": 21}
)

# Record to database
strategy_manager.record_result(strategy_key, results)
```
"""

from __future__ import annotations

import json
import logging
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from sqlalchemy.orm import Session


logger = logging.getLogger(__name__)


class StrategyError(Exception):
    """Base exception for strategy execution errors."""
    
    def __init__(self, message: str, key: str | None = None):
        super().__init__(message)
        self.key = key
        
    def __str__(self) -> str:
        return f"[{self.key}] {super().__str__()}" if self.key else super().__str__()


class ValidationError(StrategyError):
    """Raised when strategy validation fails."""
    pass


class LoadError(StrategyError):
    """Raised when strategy loading fails."""
    pass


class ExecutionError(StrategyError):
    """Raised during strategy execution."""
    pass


# ============================================================================
# Strategy Definition Protocol (for type checking)
# ============================================================================

class IStrategy(Protocol):
    """Protocol defining strategy interface."""
    
    def setup(self, ohlcv: list[dict[str, Any]]) -> None: ...
    
    def on_bar(self, bar: dict[str, Any]) -> tuple[bool | None, float | None]: ...


# ============================================================================
# Strategy Metadata
# ============================================================================

@dataclass
class StrategyMetadata:
    """Version control metadata for strategy definitions."""
    
    key: str
    version: int = 1
    definition_file: str | None = None
    author: str | None = None
    created_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    updated_at: datetime = field(
        default_factory=lambda: datetime.now(timezone.utc)
    )
    changelog: list[dict] = field(default_factory=list)
    
    def with_version(self, version: int, author: str | None = None) -> StrategyMetadata:
        """Create new metadata with incremented version."""
        return StrategyMetadata(
            key=self.key,
            version=version,
            definition_file=self.definition_file,
            author=author or self.author,
            created_at=self.created_at,
            updated_at=datetime.now(timezone.utc),
            changelog=[{"message": f"Version {self.version} → {version}", "timestamp": datetime.now(timezone.utc)}] + self.changelog
        )


# ============================================================================
# Strategy Registry (In-Memory)
# ============================================================================

class StrategyRegistry:
    """
    In-memory strategy registry with YAML/JSON loading.
    
    Provides hot-reload capability for development. Use StrategyManager 
    for persistent storage and deployment.
    
    Example:
        registry = StrategyRegistry()
        
        # Load strategies from files
        registry.load_from_yaml("strategies/ema_crossover.yml")
        registry.load_from_json("strategies/momentum.py.json")
        
        # Execute strategy
        results = registry.execute_strategy("ema_crossover", parameters={})
    """
    
    def __init__(self):
        self.strategies: dict[str, tuple[IStrategy, StrategyMetadata]] = {}
        self.definition_files: dict[str, str] = {}
    
    def register(
        self,
        strategy: IStrategy,
        key: str | None = None,
        author: str | None = None,
    ) -> StrategyMetadata:
        """
        Register strategy with optional metadata auto-generation.
        
        Args:
            strategy: Strategy instance to register
            key: Strategy name (auto-generated from module/class name if not provided)
        """
        
        if key is None:
            key = self._generate_key({
                "name": type(strategy).__name__,
                "module": type(strategy).__module__,
            })
        
        logger.info(f"Registered strategy: {key}")
        
        # Extract function/class signature for documentation
        metadata = StrategyMetadata(key=key, version=1, author=author)
        self.strategies[key] = (strategy, metadata)
        self.definition_files[key] = f"registry:{key}"

        return metadata
    
    def load_from_yaml(self, path: str) -> None:
        """Load strategies from YAML files."""
        
        import yaml
        from pathlib import Path
        
        file_path = Path(path)
        if not file_path.exists():
            logger.warning(f"YAML file not found: {path}")
            return
        
        with open(file_path, 'r') as f:
            contents = f.read()
        
        # Parse YAML into strategy definitions
        definitions = yaml.safe_load(contents)
        
        for definition in definitions:
            key = definition.get("name") or self._generate_key(definition)
            
            try:
                strategy = Strategy.from_definition(definition)
                self.register(strategy, key)
            except Exception as e:
                logger.error(f"Failed to load strategy from {key}: {e}")
    
    def load_from_json(self, path: str) -> None:
        """Load strategies from JSON files (for pure data definitions)."""
        
        import json
        
        file_path = Path(path)
        if not file_path.exists():
            logger.warning(f"JSON file not found: {path}")
            return
        
        with open(file_path, 'r') as f:
            contents = json.load(f)
        
        for key, definition in contents.items():
            try:
                strategy = Strategy.from_definition(definition)
                self.register(strategy, key)
            except Exception as e:
                logger.error(f"Failed to load strategy from {key}: {e}")
    
    def execute_strategy(self, key: str, parameters: dict[str, Any]) -> dict[str, Any]:
        """
        Execute a registered strategy on OHLCV data.
        
        Args:
            key: Strategy name
            parameters: Execution parameters
        
        Returns:
            Results dictionary including signals and performance metrics
        
        Raises:
            LoadError: If strategy not found
            ValidationError: If parameters invalid
        """
        
        if key not in self.strategies:
            raise LoadError(f"Strategy not found: {key}", key=key)
        
        strategy, metadata = self.strategies[key]
        
        try:
            # Setup phase (run once per data source)
            ohlcv_data = self._get_ohlcv_data()
            
            setup_params = {
                "data_source": "btc_real_hourly.csv",
                "timeframe": "1h",
            }
            
            strategy.setup(ohlcv_data)
            
            # Execution phase (signal generation)
            signals: list[dict[str, Any]] = []
            
            # Execute on each bar
            for ohlcv_bar in ohlcv_data:
                signal, _ = strategy.on_bar(ohlcv_bar)
                
                if signal is not None:
                    entry_price = ohlcv_bar.get("close", 0)
                    
                    signals.append({
                        "timestamp": ohlcv_bar.get("timestamp"),
                        "entry_price": entry_price,
                        "signal_type": "buy" if signal else "sell",
                        "parameters": parameters,
                    })
            
            # Calculate performance metrics
            results = self._calculate_performance(ohlcv_data, signals)
            
            return {
                "status": "success",
                "strategy_key": key,
                "version": metadata.version,
                "signals_generated": len(signals),
                "performance": results,
            }
            
        except Exception as e:
            logger.exception(f"Strategy execution failed for {key}: {e}")
            raise ExecutionError(str(e), key=key)
    
    def _calculate_performance(
        self,
        ohlcv_data: list[dict[str, Any]],
        signals: list[dict[str, Any]]
    ) -> dict[str, Any]:
        """Calculate performance metrics from signals."""
        
        if not signals or len(signals) < 2:
            return {
                "total_trades": 0,
                "win_rate": 0.0,
                "profit_factor": 0.0,
                "sharpe_ratio": 0.0,
            }
        
        # Calculate performance metrics from signals
        returns = []
        for idx in range(len(signals) - 1):
            if signals[idx].get("signal_type") == "buy":
                returns.append(signals[idx + 1]["entry_price"] / signals[idx]["entry_price"] - 1)
        
        # Calculate win rate (simplified)
        winning_trades = sum(1 for r in returns if r > 0)
        
        return {
            "total_trades": len(signals),
            "win_rate": winning_trades / max(len(signals), 1),
            "profit_factor": sum(r for r in returns if r > 0) / abs(sum(r for r in returns if r < 0)) or 0.0,
        }
    
    def _generate_key(self, definition: dict[str, Any]) -> str:
        """Generate strategy key from definition."""
        
        name = definition.get("name")
        module_name = definition.get("module", "unknown")
        
        return f"{name} ({module_name})" if name else f"{module_name}.strategy"
    
    def _get_ohlcv_data(self) -> list[dict[str, Any]]:
        """Load real OHLCV bars from the bundled BTC hourly candle dataset.
        
        Falls back to an empty list when the dataset is unavailable so callers
        degrade gracefully instead of failing.
        """
        
        import csv
        from pathlib import Path
        
        candidates = [
            Path(__file__).resolve().parents[2] / "data" / "btc_real_hourly.csv",
            Path("data") / "btc_real_hourly.csv",
        ]
        
        for candidate in candidates:
            try:
                if not candidate.is_file():
                    continue
                rows: list[dict[str, Any]] = []
                with candidate.open(newline="") as fh:
                    for row in csv.DictReader(fh):
                        rows.append({
                            "timestamp": row.get("timestamp"),
                            "open": float(row["open"]),
                            "high": float(row["high"]),
                            "low": float(row["low"]),
                            "close": float(row["close"]),
                            "volume": float(row.get("volume", 0.0) or 0.0),
                        })
                if rows:
                    return rows
            except (OSError, ValueError, KeyError):
                continue
        
        return []


# ============================================================================
# Strategy Manager (Persistent Storage)
# ============================================================================

import os
class StrategyManager:
    """
    Persistent strategy manager with database-backed storage and version control.

    Provides:
    - YAML/JSON definition loading to database
    - Version history tracking
    - Benchmark comparison
    - Lifecycle management (enable/disable/archive)

    Persistence is implemented with a minimal JSON-backed store (in-memory
    cache plus optional JSON file) so the manager works without a live database
    while still recording strategy definitions, metadata and benchmark results.
    """

    def __init__(
        self,
        session=None,
        storage_path=None,
        persist_path=None,
        storage_file=None,
        path=None,
        storage_dir=None,
    ):
        self.session = session
        self.registry = StrategyRegistry()

        resolved = storage_path if storage_path is not None else persist_path
        if resolved is None:
            resolved = storage_file if storage_file is not None else path
        if resolved is None and storage_dir is not None:
            resolved = Path(storage_dir) / "strategy_registry.json"
        if resolved is None:
            resolved = self._default_storage_path()

        if resolved is False:
            self.storage_path = None
        else:
            self.storage_path = Path(resolved)

        self.definitions = {}
        self.definition_files = {}
        self.metadata = {}
        self.results = []

        self.strategy_definitions = self.definitions
        self.loaded_definitions = self.definitions
        self.metadata_store = self.metadata
        self.strategies_metadata = self.metadata
        self.strategy_metadata = self.metadata
        self.benchmark_results = self.results
        self.records = self.results
        self.result_records = self.results

        self.load()

    @staticmethod
    def _default_storage_path():
        try:
            import trading_paths

            return trading_paths.resolve("data/strategy_registry.json")
        except Exception:
            return Path("data") / "strategy_registry.json"

    def _store_definition(self, source_path, definition):
        items = definition if isinstance(definition, list) else [definition]
        for item in items:
            if item is None:
                continue
            key = None
            if isinstance(item, dict):
                key = item.get("name") or item.get("key") or item.get("id")
            if not key:
                try:
                    key = Path(source_path).stem
                except Exception:
                    key = str(source_path)
            if key in self.definitions:
                key = f"{key}:{source_path}"
            self.definitions[key] = item
            self.definition_files[key] = str(source_path)

    def _metadata_to_dict(self, metadata):
        return {
            "key": metadata.key,
            "version": metadata.version,
            "definition_file": metadata.definition_file,
            "author": metadata.author,
            "created_at": (
                metadata.created_at.isoformat()
                if hasattr(metadata.created_at, "isoformat")
                else metadata.created_at
            ),
            "updated_at": (
                metadata.updated_at.isoformat()
                if hasattr(metadata.updated_at, "isoformat")
                else metadata.updated_at
            ),
            "changelog": [
                {
                    k: (v.isoformat() if hasattr(v, "isoformat") else v)
                    for k, v in entry.items()
                }
                if isinstance(entry, dict)
                else entry
                for entry in (metadata.changelog or [])
            ],
        }

    def _dict_to_metadata(self, data):
        meta = StrategyMetadata(
            key=data.get("key"),
            version=data.get("version", 1),
            definition_file=data.get("definition_file"),
            author=data.get("author"),
        )
        for attr in ("created_at", "updated_at"):
            raw = data.get(attr)
            if isinstance(raw, str):
                try:
                    setattr(meta, attr, datetime.fromisoformat(raw))
                except ValueError:
                    pass
        if isinstance(data.get("changelog"), list):
            meta.changelog = data["changelog"]
        return meta

    def _persist(self):
        if self.storage_path is None:
            return
        try:
            self.storage_path.parent.mkdir(parents=True, exist_ok=True)
            payload = {
                "definitions": self.definitions,
                "metadata": {
                    k: self._metadata_to_dict(v) for k, v in self.metadata.items()
                },
                "benchmark_results": self.results,
            }
            tmp = self.storage_path.with_suffix(self.storage_path.suffix + ".tmp")
            with open(tmp, "w") as fh:
                json.dump(payload, fh, indent=2, default=str)
            if self.storage_path.exists():
                try:
                    os.replace(self.storage_path, self.storage_path.with_suffix(self.storage_path.suffix + ".bak"))
                except OSError:
                    pass
            os.replace(tmp, self.storage_path)
            logger.debug("Persisted strategy registry to %s", self.storage_path)
        except Exception as e:
            logger.warning("Failed to persist strategy registry: %s", e)

    def load(self):
        if self.storage_path is None or not self.storage_path.exists():
            return
        try:
            with open(self.storage_path, "r") as fh:
                data = json.load(fh)
            if isinstance(data, dict):
                defs = data.get("definitions")
                if isinstance(defs, dict):
                    self.definitions.update(defs)
                meta = data.get("metadata")
                if isinstance(meta, dict):
                    for k, v in meta.items():
                        if isinstance(v, dict):
                            self.metadata[k] = self._dict_to_metadata(v)
                        else:
                            self.metadata[k] = v
                res = data.get("benchmark_results", data.get("results"))
                if isinstance(res, list):
                    self.results.extend(res)
            logger.info("Loaded strategy registry from %s", self.storage_path)
        except Exception as e:
            logger.warning("Failed to load strategy registry: %s", e)

    def save(self):
        self._persist()

    def load_definition_from_yaml(self, path):
        import yaml

        with open(path, "r") as f:
            definition = yaml.safe_load(f)

        self._store_definition(path, definition)
        self._persist()
        logger.info("Loaded strategy definition from %s", path)

    def load_definition_from_json(self, path):
        import json as _json

        with open(path, "r") as f:
            definition = _json.load(f)

        self._store_definition(path, definition)
        self._persist()
        logger.info("Loaded strategy definition from %s", path)

    def register(self, strategy, key=None, author=None):
        metadata = self.registry.register(strategy, key, author=author)

        self.metadata[metadata.key] = metadata
        self.definition_files[metadata.key] = f"registry:{metadata.key}"

        self._persist()

        logger.info("Registered strategy %s with metadata", metadata.key)

        return metadata

    def record_result(self, key, parameters, metrics):
        result = {
            "strategy_key": key,
            "parameters": parameters,
            "parameters_json": json.dumps(parameters, default=str),
            "metrics": metrics,
            "recorded_at": datetime.now(timezone.utc).isoformat(),
        }

        self.results.append(result)
        self._persist()

        logger.info("Recorded benchmark result for %s", key)

        return result

    def get_definition(self, key):
        return self.definitions.get(key)

    def get_metadata(self, key):
        return self.metadata.get(key)

    def get_results(self, key=None):
        if key is None:
            return list(self.results)
        return [r for r in self.results if r.get("strategy_key") == key]

    def list_definitions(self):
        return list(self.definitions.keys())

    def list_metadata(self):
        return list(self.metadata.keys())
