"""Minimal import smoke test for the memland placeholder package."""

from __future__ import annotations

import memland


def test_package_version() -> None:
    assert memland.__version__ == "0.1.0"
