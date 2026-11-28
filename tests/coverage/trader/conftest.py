from __future__ import annotations

import os
import shutil
import tempfile

import pytest


@pytest.fixture(autouse=True)
def _isolate_trading_data_dir():
    prev = os.environ.get("TRADING_DATA_DIR")
    tmp = tempfile.mkdtemp(prefix="covtest-trader-data-")
    os.environ["TRADING_DATA_DIR"] = tmp
    try:
        yield tmp
    finally:
        if prev is None:
            os.environ.pop("TRADING_DATA_DIR", None)
        else:
            os.environ["TRADING_DATA_DIR"] = prev
        shutil.rmtree(tmp, ignore_errors=True)
