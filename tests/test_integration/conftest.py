"""Live-API tests: skipped unless pytest is run with ``-m integration``."""

from __future__ import annotations

import pytest


def pytest_collection_modifyitems(config, items):
    markexpr = config.getoption("markexpr") or ""
    if "integration" in markexpr and "not integration" not in markexpr:
        return
    skip = pytest.mark.skip(reason="live-API test; run with -m integration")
    for item in items:
        if "integration" in item.keywords:
            item.add_marker(skip)
