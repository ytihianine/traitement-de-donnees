from pathlib import Path

import pytest

from modules.infra.database.sqlite import SQLiteAdapter


@pytest.fixture
def db_path(tmp_path: Path) -> Path:
    path = tmp_path / "test.db"
    SQLiteAdapter(db_path=path).execute('CREATE TABLE items (id INTEGER PRIMARY KEY, "order" TEXT)')
    return path


def _ids(db_path: Path) -> list[int]:
    """Read ids from a new connection, to see only committed data."""
    return [row["id"] for row in SQLiteAdapter(db_path=db_path).fetch_all("SELECT id FROM items ORDER BY id")]


def test_transaction_commits_all_calls_at_the_end(db_path: Path) -> None:
    db = SQLiteAdapter(db_path=db_path)

    with db.transaction():
        db.insert(table="items", data={"id": 1})
        db.copy_rows(table="items", columns=["id", "order"], rows=[(2, "a"), (3, None)])
        assert _ids(db_path) == []

    assert _ids(db_path) == [1, 2, 3]


def test_transaction_rolls_back_every_call_when_the_block_raises(db_path: Path) -> None:
    db = SQLiteAdapter(db_path=db_path)

    with pytest.raises(RuntimeError), db.transaction():
        db.insert(table="items", data={"id": 1})
        raise RuntimeError("failure")

    assert _ids(db_path) == []
    db.insert(table="items", data={"id": 2})
    assert _ids(db_path) == [2]


def test_nested_transaction_rolls_back_to_its_savepoint(db_path: Path) -> None:
    db = SQLiteAdapter(db_path=db_path)

    with db.transaction():
        db.insert(table="items", data={"id": 1})
        with pytest.raises(RuntimeError), db.transaction():
            db.insert(table="items", data={"id": 2})
            raise RuntimeError("inner failure")
        db.insert(table="items", data={"id": 3})

    assert _ids(db_path) == [1, 3]


def test_copy_rows_returns_row_count(db_path: Path) -> None:
    db = SQLiteAdapter(db_path=db_path)

    assert db.copy_rows(table="main.items", columns=["id", "order"], rows=iter([(1, "x"), (2, "y")])) == 2
    assert _ids(db_path) == [1, 2]
