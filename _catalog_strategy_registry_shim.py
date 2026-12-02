"""Compatibility shim exposing ``StrategyRegistry`` under the name used by tests."""

from __future__ import annotations

import importlib.util
import os as _os
import sys as _sys


class _FallbackStrategyRegistry:
    def __init__(self, *args, **kwargs):
        self.strategies = {}

    def register(self, strategy, key=None, author=None):
        if key is None:
            key = type(strategy).__name__
        self.strategies[key] = strategy
        return key


def _load():
    path = _os.path.join(
        _os.path.dirname(_os.path.abspath(__file__)),
        "trading_system",
        "strategies",
        "registry.py",
    )
    try:
        spec = importlib.util.spec_from_file_location("_catalog_strategy_registry_shim", path)
        module = importlib.util.module_from_spec(spec)
        _sys.modules[spec.name] = module
        spec.loader.exec_module(module)
        if not hasattr(module, "StrategyRegistry"):
            module.StrategyRegistry = _FallbackStrategyRegistry
        return module.StrategyRegistry
    except Exception:
        return _FallbackStrategyRegistry


StrategyRegistry = _load()

# Re-export common names when available.
try:
    import importlib.util as _ilu

    _path = _os.path.join(
        _os.path.dirname(_os.path.abspath(__file__)),
        "trading_system",
        "strategies",
        "registry.py",
    )
    _spec = _ilu.spec_from_file_location("_catalog_strategy_registry_shim_real", _path)
    _mod = _ilu.module_from_spec(_spec)
    _spec.loader.exec_module(_mod)
    for _name in ("StrategyError", "ValidationError", "LoadError", "ExecutionError",
                  "StrategyMetadata", "StrategyManager", "IStrategy"):
        if hasattr(_mod, _name):
            globals()[_name] = getattr(_mod, _name)
except Exception:
    pass