from __future__ import annotations

import sys
from datetime import date
from pathlib import Path

import pytest

RAIZ = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(RAIZ / "src"))
sys.path.insert(0, str(RAIZ / "tools"))

from tests.fixtures.snapshots_sinteticos import generar  # noqa: E402


@pytest.fixture
def landing(tmp_path: Path) -> Path:
    base = tmp_path / "landing"
    generar(base, date(2026, 11, 17), dias=7)  # 17..23 nov
    return base
