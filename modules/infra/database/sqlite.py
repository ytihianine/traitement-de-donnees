"""SQLite database handler implementation."""

import logging
import sqlite3
import time
from collections.abc import Iterable, Iterator, Sequence
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import pandas as pd

from modules.infra.database.base import DBInterface


@dataclass()
class SQLiteAdapter(DBInterface):
    """Handler for SQLite database operations using sqlite3."""

    db_path: Path
    _conn: sqlite3.Connection | None = None
    _transaction_depth: int = 0

    @property
    def conn(self) -> sqlite3.Connection:
        """Lazy initialization of SQLite connection."""
        if self._conn is None:
            self._conn = sqlite3.connect(self.db_path)
            self._conn.row_factory = sqlite3.Row  # enables dict-like access
        return self._conn

    @property
    def connection(self) -> dict[str, Any]:
        return {"path": self.db_path}

    def get_uri(self) -> str:
        """Return a SQLite URI."""
        return f"sqlite:///{self.db_path}"

    def get_conn(self) -> Any:
        return self.conn

    def _commit(self) -> None:
        """Commit, unless a transaction() block is open: the block commits when it ends."""
        if self._transaction_depth == 0:
            self.conn.commit()

    def execute(self, query: str, parameters: tuple[Any, ...] | dict[str, Any] | None = None) -> None:
        """Execute a query without returning results."""
        start_time = time.time()
        cur = self.conn.cursor()
        cur.execute(query, parameters or ())
        self._commit()
        logging.debug(f"Query executed in {time.time() - start_time:.2f}s")

    def fetch_one(
        self, query: str, parameters: tuple[Any, ...] | dict[str, Any] | None = None
    ) -> dict[str, Any] | None:
        """Fetch a single row as a dictionary."""
        start_time = time.time()
        cur = self.conn.cursor()
        cur.execute(query, parameters or ())
        row = cur.fetchone()
        logging.debug(f"Query executed in {time.time() - start_time:.2f}s")
        return dict(row) if row else None

    def fetch_all(self, query: str, parameters: tuple[Any, ...] | dict[str, Any] | None = None) -> list[dict[str, Any]]:
        """Fetch all rows as a list of dictionaries."""
        start_time = time.time()
        cur = self.conn.cursor()
        cur.execute(query, parameters or ())
        rows = cur.fetchall()
        logging.debug(f"Query executed in {time.time() - start_time:.2f}s")
        return [dict(row) for row in rows]

    def fetch_df(self, query: str, parameters: tuple[Any, ...] | dict[str, Any] | None = None) -> pd.DataFrame:
        """Fetch results as a pandas DataFrame."""
        start_time = time.time()
        df = pd.read_sql_query(sql=query, con=self.conn, params=parameters)  # type: ignore
        logging.debug(f"Query executed in {time.time() - start_time:.2f}s")
        return df

    def fetch_table_columns(self, schema: str, table: str, sorted: bool = True) -> list[str]:
        """Fetch the column names of a table."""
        raise NotImplementedError("SQLiteAdapter does not support fetch_table_columns().")

    def fetch_table_pk(self, schema: str, table: str) -> list[str]:
        """Fetch the primary key column of a table."""
        raise NotImplementedError("SQLiteAdapter does not support fetch_table_pk().")

    def insert(self, table: str, data: dict[str, Any]) -> None:
        """Insert a single row into a table."""
        columns = list(data.keys())
        values = list(data.values())
        placeholders = ["?"] * len(columns)

        query = f"""
            INSERT INTO {table} ({', '.join(columns)})
            VALUES ({', '.join(placeholders)})
        """
        self.execute(query, tuple(values))

    def bulk_insert(self, table: str, data: list[dict[str, Any]]) -> None:
        """Insert multiple rows into a table."""
        if not data:
            return

        columns = list(data[0].keys())
        placeholders = ["?"] * len(columns)

        query = f"""
            INSERT INTO {table} ({', '.join(columns)})
            VALUES ({', '.join(placeholders)})
        """

        values = [tuple(row[col] for col in columns) for row in data]
        start_time = time.time()
        cur = self.conn.cursor()
        cur.executemany(query, values)
        self._commit()
        logging.debug(f"Bulk insert executed in {time.time() - start_time:.2f}s")

    def update(self, table: str, data: dict[str, Any], where: dict[str, Any]) -> None:
        """Update rows in a table."""
        set_clause = ", ".join([f"{k} = ?" for k in data])
        where_clause = " AND ".join([f"{k} = ?" for k in where])

        query = f"""
            UPDATE {table}
            SET {set_clause}
            WHERE {where_clause}
        """

        parameters = tuple(data.values()) + tuple(where.values())
        self.execute(query, parameters)

    def delete(self, table: str, where: dict[str, Any]) -> None:
        """Delete rows from a table."""
        where_clause = " AND ".join([f"{k} = ?" for k in where])

        query = f"""
            DELETE FROM {table}
            WHERE {where_clause}
        """
        self.execute(query, tuple(where.values()))

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """Run every call made inside the ``with`` block in a single transaction.

        The transaction is committed when the block exits normally and rolled back when it raises.
        A nested ``transaction()`` opens a savepoint.
        """
        savepoint = f"transaction_{self._transaction_depth}"
        self.conn.execute(f"SAVEPOINT {savepoint}")
        self._transaction_depth += 1
        try:
            yield
        except BaseException:
            self.conn.execute(f"ROLLBACK TO SAVEPOINT {savepoint}")
            raise
        finally:
            self._transaction_depth -= 1
            # Releasing the outermost savepoint commits the transaction.
            self.conn.execute(f"RELEASE SAVEPOINT {savepoint}")

    def copy_rows(self, table: str, columns: Sequence[str], rows: Iterable[Sequence[Any]]) -> int:
        """Bulk load rows with a batched INSERT (SQLite has no COPY)."""
        quoted_table = ".".join(_quote_identifier(part) for part in table.split("."))
        quoted_columns = ", ".join(_quote_identifier(column) for column in columns)
        placeholders = ", ".join(["?"] * len(columns))
        query = f"INSERT INTO {quoted_table} ({quoted_columns}) VALUES ({placeholders})"

        start_time = time.time()
        cur = self.conn.cursor()
        cur.executemany(query, rows)
        self._commit()
        logging.debug(f"Bulk load executed in {time.time() - start_time:.2f}s")
        return cur.rowcount


def _quote_identifier(name: str) -> str:
    """Quote a SQLite identifier."""
    return '"' + name.replace('"', '""') + '"'
