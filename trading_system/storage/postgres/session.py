"""Compatibility shim to canonical storage.postgres.session."""

from __future__ import annotations

import importlib.util
import os

_REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", "..", ".."))
_CANONICAL_PATH = os.path.join(_REPO_ROOT, "storage", "postgres", "session.py")

_spec = importlib.util.spec_from_file_location("_canonical_storage_postgres_session", _CANONICAL_PATH)
_canonical = importlib.util.module_from_spec(_spec)
assert _spec.loader is not None
_spec.loader.exec_module(_canonical)

for _name in list(getattr(_canonical, "__all__", [])):
    globals()[_name] = getattr(_canonical, _name)

__all__ = list(getattr(_canonical, "__all__", []))
