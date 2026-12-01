"""Tests for FSInterface: the operations it declares and the methods it implements for every file system."""

import re
from pathlib import Path

import pytest

from modules.infra.file_system.base import FSInterface


def _unused(*args: object, **kwargs: object) -> None:
    raise AssertionError("not called by the base methods under test")


class OnlyExists(FSInterface):
    """File system that only knows which files exist: the base methods rely on nothing else."""

    def __init__(self, *existing: str) -> None:
        self._existing = set(existing)

    def exists(self, file_path: str | Path) -> bool:
        return str(file_path) in self._existing

    read = write = delete = delete_single = get_metadata = list_files = move = copy = _unused


def test_file_systems_must_provide_every_file_operation() -> None:
    assert FSInterface.__abstractmethods__ == {
        "read",
        "write",
        "delete",
        "delete_single",
        "exists",
        "get_metadata",
        "list_files",
        "move",
        "copy",
    }


def test_validate_accepts_an_existing_file() -> None:
    assert OnlyExists("data/file.csv").validate("data/file.csv") is True


def test_validate_rejects_a_missing_file() -> None:
    with pytest.raises(FileNotFoundError, match=re.escape("File not found: data/missing.csv")):
        OnlyExists().validate("data/missing.csv")


def test_get_absolute_path_leaves_the_path_unchanged_by_default() -> None:
    assert OnlyExists().get_absolute_path("data/file.csv") == Path("data/file.csv")
