from __future__ import annotations

import shutil
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture()
def project_root(tmp_path: Path) -> Path:
    """Isolated project root with real config, empty data directories."""
    shutil.copytree(REPO_ROOT / "config", tmp_path / "config")
    return tmp_path
