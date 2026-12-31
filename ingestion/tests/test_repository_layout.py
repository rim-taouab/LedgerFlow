"""Phase 0: the repository scaffolding is in place.

These checks keep the agreed project structure from silently drifting as later
phases add code. They assert on directories and key files, not on contents.
"""

from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]

REQUIRED_DIRS = [
    "postgres",
    "debezium",
    "ingestion/tests",
    "dbt",
    "orchestration/platform_orchestration",
    "monitoring",
    "docs/decisions",
    ".github/workflows",
]

REQUIRED_FILES = [
    "pyproject.toml",
    "Makefile",
    "README.md",
    ".gitignore",
    ".env.example",
    ".github/workflows/ci.yml",
]


@pytest.mark.parametrize("rel", REQUIRED_DIRS)
def test_required_directory_exists(rel: str) -> None:
    assert (REPO_ROOT / rel).is_dir(), f"missing directory: {rel}"


@pytest.mark.parametrize("rel", REQUIRED_FILES)
def test_required_file_exists(rel: str) -> None:
    path = REPO_ROOT / rel
    assert path.is_file(), f"missing file: {rel}"
    assert path.stat().st_size > 0, f"file is empty: {rel}"


def test_gitignore_protects_secrets_and_data() -> None:
    gitignore = (REPO_ROOT / ".gitignore").read_text(encoding="utf-8")
    for pattern in (".env", "*.p8", "data/"):
        assert pattern in gitignore, f".gitignore must ignore {pattern}"
