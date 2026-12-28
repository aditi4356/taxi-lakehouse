"""Helper for importing scripts/explore_raw.py cleanly in tests."""

from __future__ import annotations

import importlib.util
from pathlib import Path


def run_explore_on_dir(raw_dir: Path, months: list[str]) -> dict:
    script_path = Path(__file__).resolve().parent.parent / "scripts" / "explore_raw.py"
    spec = importlib.util.spec_from_file_location("explore_raw", script_path)
    assert spec and spec.loader
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module.explore_files(raw_dir, months)
