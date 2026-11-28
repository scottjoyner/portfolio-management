import os
import sys
import types
from unittest.mock import MagicMock

# Guard: keep the real declarative Base available even though we replace the
# storage.postgres.models module below.
try:
    from storage.postgres.models import Base as _RealBase
    from storage.postgres.models import StrategyConfig as _RealStrategyConfig
    from storage.postgres.models import Order as _RealOrder
except Exception:
    import importlib.util as _ilu

    _repo_root = os.path.dirname(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))))
    _base_path = os.path.join(_repo_root, "storage", "postgres", "models.py")
    _base_spec = _ilu.spec_from_file_location("_real_storage_postgres_models_guard_portfolio", _base_path)
    _base_mod = _ilu.module_from_spec(_base_spec)
    assert _base_spec.loader is not None
    _base_spec.loader.exec_module(_base_mod)
    _RealBase = _base_mod.Base
    _RealStrategyConfig = getattr(_base_mod, "StrategyConfig", None)
    _RealOrder = getattr(_base_mod, "Order", None)


def _build_fake_storage_postgres_models():
    """portfolio.manager imports CapitalBucket/Portfolio/PortfolioSleeve from
    storage.postgres.models, but that module does not define them (clear bug:
    wrong import target). Inject a stub module so the module is importable for
    testing without modifying source. Reported as a bug."""
    mod = types.ModuleType("storage.postgres.models")

    class CapitalBucket:
        id = MagicMock()
        portfolio_id = MagicMock()

        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    class Portfolio:
        id = MagicMock()

        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    class PortfolioSleeve:
        portfolio_id = MagicMock()
        name = MagicMock()

        def __init__(self, **kwargs):
            self.__dict__.update(kwargs)

    mod.CapitalBucket = CapitalBucket
    mod.Portfolio = Portfolio
    mod.PortfolioSleeve = PortfolioSleeve
    mod.Base = _RealBase
    if _RealStrategyConfig is not None:
        mod.StrategyConfig = _RealStrategyConfig
    if _RealOrder is not None:
        mod.Order = _RealOrder
    return mod


_fake = _build_fake_storage_postgres_models()
sys.modules["storage.postgres.models"] = _fake

