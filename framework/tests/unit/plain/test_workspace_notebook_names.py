"""A Databricks Git folder imports `.ipynb` and source-format `.py` files as notebooks named without their extension;
two of them on the same path make every clone and pull of the repo fail (issue #265)."""

from collections import defaultdict
import os
from pathlib import Path
import subprocess


def _notebook_paths_by_workspace_name() -> dict[str, list[str]]:
    root = Path(__file__).resolve().parents[4]
    # git hooks (pre-push) export GIT_DIR, which would make git ignore cwd
    env = {k: v for k, v in os.environ.items() if not k.startswith("GIT_")}
    files = subprocess.check_output(["git", "ls-files", "*.ipynb", "*.py"], cwd=root, env=env, text=True).splitlines()

    names: dict[str, list[str]] = defaultdict(list)
    for f in files:
        path = root / f
        if path.suffix == ".py" and not path.read_text(errors="ignore").startswith("# Databricks notebook source"):
            continue
        names[str(Path(f).with_suffix(""))].append(f)
    return names


def test_no_two_notebooks_share_a_workspace_name():
    clashes = {name: paths for name, paths in _notebook_paths_by_workspace_name().items() if len(paths) > 1}

    assert clashes == {}
