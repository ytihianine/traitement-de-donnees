"""Tests for the DBInterface interface.

Each method has an empty body: if it lost its @abstractmethod, an implementation that forgets it
would silently return None instead of failing when it is instantiated.
"""

from modules.infra.database.base import DBInterface


def test_adapters_must_provide_every_database_operation() -> None:
    assert DBInterface.__abstractmethods__ == {
        "connection",
        "get_uri",
        "get_conn",
        "execute",
        "fetch_one",
        "fetch_all",
        "fetch_df",
        "fetch_table_columns",
        "fetch_table_pk",
        "insert",
        "bulk_insert",
        "update",
        "delete",
        "transaction",
        "copy_rows",
    }
