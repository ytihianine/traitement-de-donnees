"""Base database handler interface and types."""

from abc import ABC, abstractmethod
from collections.abc import Iterable, Sequence
from contextlib import AbstractContextManager
from typing import Any

import pandas as pd


class DBInterface(ABC):
    """Base class for database operations."""

    @property
    @abstractmethod
    def connection(self) -> dict[str, Any]: ...

    @abstractmethod
    def get_uri(self) -> str:
        """Get the database URI."""
        pass

    @abstractmethod
    def get_conn(self) -> Any: ...

    @abstractmethod
    def execute(self, query: str, parameters: tuple[Any, ...] | dict[str, Any] | None = None) -> None:
        """Execute a query without returning results."""
        pass

    @abstractmethod
    def fetch_one(
        self, query: str, parameters: tuple[Any, ...] | dict[str, Any] | None = None
    ) -> dict[str, Any] | None:
        """Fetch a single row as a dictionary."""
        pass

    @abstractmethod
    def fetch_all(self, query: str, parameters: tuple[Any, ...] | dict[str, Any] | None = None) -> list[dict[str, Any]]:
        """Fetch all rows as a list of dictionaries."""
        pass

    @abstractmethod
    def fetch_df(self, query: str, parameters: tuple[Any, ...] | dict[str, Any] | None = None) -> pd.DataFrame:
        """Fetch results as a pandas DataFrame."""
        pass

    @abstractmethod
    def fetch_table_columns(self, schema: str, table: str, sorted: bool = True) -> list[str]:
        """Fetch the column names of a table.

        Args:
            schema: Schema name.
            table: Table name.
            sorted: Whether to return the column names sorted.

        Returns:
            List of column names.
        """
        pass

    @abstractmethod
    def fetch_table_pk(self, schema: str, table: str) -> list[str]:
        """Fetch the primary key column of a table."""
        pass

    @abstractmethod
    def insert(self, table: str, data: dict[str, Any]) -> None:
        """Insert a single row into a table."""
        pass

    @abstractmethod
    def bulk_insert(self, table: str, data: list[dict[str, Any]]) -> None:
        """Insert multiple rows into a table."""
        pass

    @abstractmethod
    def update(self, table: str, data: dict[str, Any], where: dict[str, Any]) -> None:
        """Update rows in a table."""
        pass

    @abstractmethod
    def delete(self, table: str, where: dict[str, Any]) -> None:
        """Delete rows from a table."""
        pass

    @abstractmethod
    def transaction(self) -> AbstractContextManager[None]:
        """Run every call made inside the ``with`` block in a single transaction.

        The transaction is committed when the block exits normally and rolled back when it raises.
        A nested ``transaction()`` opens a savepoint.

        Example:
            with db.transaction():
                db.execute("DELETE FROM my_schema.my_table")
                db.copy_rows(table="my_schema.my_table", columns=["id"], rows=[(1,), (2,)])
        """

    @abstractmethod
    def copy_rows(self, table: str, columns: Sequence[str], rows: Iterable[Sequence[Any]]) -> int:
        """Bulk load rows into a table.

        Args:
            table: Target table, ``table`` or ``schema.table``.
            columns: Target column names, in the order of the values in each row.
            rows: Rows of Python values. ``None`` is loaded as NULL.

        Returns:
            Number of rows loaded.
        """
