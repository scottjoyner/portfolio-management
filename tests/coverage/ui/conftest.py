"""Autouse fixture to clean up sys.modules pollution from patch.dict(None) tests."""

import importlib
import sys
import pytest


@pytest.fixture(autouse=True)
def _clean_sys_modules():
    """Remove None entries from sys.modules after each test to prevent
    import cache pollution that breaks subsequent test collection."""
    yield
    # Clean up any None entries that were left behind
    to_remove = [k for k, v in list(sys.modules.items()) if v is None]
    for k in to_remove:
        del sys.modules[k]
    importlib.invalidate_caches()
