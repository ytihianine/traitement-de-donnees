"""PostgreSQL database handler implementation, built on psycopg 3."""

from __future__ import annotations

import logging
import time
from contextlib import contextmanager
from typing import TYPE_CHECKING, Any, LiteralString, cast

import pandas as pd
import psycopg
from psycopg import sql
from psycopg.rows import dict_row, tuple_row

from modules.infra.database.base import DBInterface

if TYPE_CHECKING:
    from collections.abc import Iterable, Iterator, Sequence

    from airflow.providers.postgres.hooks.postgres import PostgresHook
    from psycopg.abc import QueryNoTemplate

logger = logging.getLogger(name=__name__)

# Queries accepted by the adapter: plain SQL text, or SQL composed with psycopg.sql.
type PgQuery = str | sql.SQL | sql.Composed
type PgParameters = tuple[Any, ...] | dict[str, Any] | None


def table_identifier(table: str) -> sql.Identifier:
    """Quote a ``table`` or ``schema.table`` name as a SQL identifier."""
    return sql.Identifier(*table.split("."))


def column_list(columns: Iterable[str]) -> sql.Composed:
    """Quote column names as a comma-separated SQL identifier list."""
    return sql.SQL(", ").join(sql.Identifier(column) for column in columns)


def _assignments(columns: Iterable[str], separator: LiteralString) -> sql.Composed:
    """Build ``"col" = %s`` clauses joined by ``separator``."""
    return sql.SQL(separator).join(
        sql.SQL("{column} = {value}").format(column=sql.Identifier(column), value=sql.Placeholder())
        for column in columns
    )


def _rows_to_dataframe(rows: list[tuple[Any, ...]], columns: list[str]) -> pd.DataFrame:
    """Build a DataFrame the way ``pandas.read_sql`` does.

    Decimals are coerced to floats and timezone-aware columns are converted to UTC.
    """
    df = pd.DataFrame.from_records(data=rows, columns=columns, coerce_float=True)
    for position, dtype in enumerate(df.dtypes):
        if isinstance(dtype, pd.DatetimeTZDtype):
            df.isetitem(position, df.iloc[:, position].dt.tz_convert("UTC").array)
    return df


class PgAdapter(DBInterface):
    """Handler for PostgreSQL database operations, using psycopg 3 in every mode.

    The connection is resolved in one of two ways:
    - Airflow mode: ``connection_id`` of an Airflow connection. The connection is opened by
      ``PostgresHook``, which applies the connection extras (sslmode, options, IAM...).
    - Local mode: explicit ``host``, ``port``, ``dbname``, ``user`` and ``password``.

    Each call opens its own connection and commits when it succeeds, unless it runs inside
    ``transaction()``: every call in the block then shares one connection and one transaction.

    Queries can be plain strings or ``psycopg.sql`` compositions. Build dynamic identifiers
    (schemas, tables, columns) with ``sql.Identifier``, never with string formatting.
    """

    def __init__(
        self,
        connection_id: str | None = None,
        *,
        host: str | None = None,
        port: int = 5432,
        dbname: str | None = None,
        user: str | None = None,
        password: str | None = None,
    ):
        """Initialize with either an Airflow connection ID or local connection parameters.

        Args:
            connection_id: Airflow connection ID (Airflow mode).
            host: Database host (local mode).
            port: Database port (local mode, default 5432).
            dbname: Database name (local mode).
            user: Database user (local mode).
            password: Database password (local mode).
        """
        if connection_id and host:
            raise ValueError("Provide either connection_id (Airflow) or host/dbname/user/password (local), not both.")
        if not connection_id and not host:
            raise ValueError("Provide either connection_id (Airflow) or host/dbname/user/password (local).")

        self._use_airflow = connection_id is not None
        self.connection_id = connection_id
        self._local_params: dict[str, Any] = {}
        if not self._use_airflow:
            self._local_params = {
                "host": host,
                "port": port,
                "dbname": dbname,
                "user": user,
                "password": password,
            }

        self._hook: PostgresHook | None = None
        self._transaction_conn: psycopg.Connection[Any] | None = None

    @property
    def hook(self) -> PostgresHook:
        """Lazy initialization of PostgresHook (Airflow mode only)."""
        if not self._use_airflow:
            raise RuntimeError("hook is not available in local mode. Use get_conn() instead.")
        if self._hook is None:
            from airflow.providers.postgres.hooks.postgres import PostgresHook

            self._hook = PostgresHook(postgres_conn_id=self.connection_id)
        return self._hook

    @property
    def connection(self) -> dict[str, Any]:
        """Connection parameters, with the Airflow keys (host, port, schema, login, password) in both modes."""
        if self._use_airflow:
            return self.hook.connection.to_dict()
        p = self._local_params
        return {
            "host": p["host"],
            "port": p["port"],
            "schema": p["dbname"],
            "login": p["user"],
            "password": p["password"],
        }

    def get_uri(self) -> str:
        """Get the database URI."""
        if self._use_airflow:
            return self.hook.get_uri()
        p = self._local_params
        return f"postgresql://{p['user']}:****@{p['host']}:{p['port']}/{p['dbname']}"

    def get_conn(self) -> psycopg.Connection[Any]:
        """Open a new psycopg 3 connection. The caller is responsible for closing it."""
        if not self._use_airflow:
            return psycopg.connect(**self._local_params)

        conn = self.hook.get_conn()
        if not isinstance(conn, psycopg.Connection):
            conn.close()
            raise RuntimeError(
                "PostgresHook returned a psycopg2 connection. PgAdapter requires psycopg 3: "
                "install psycopg and SQLAlchemy 2.x so that the Postgres provider uses it."
            )
        return conn

    # ------------------------------------------------------------------
    # Connection and transaction handling
    # ------------------------------------------------------------------

    @contextmanager
    def _connection(self) -> Iterator[psycopg.Connection[Any]]:
        """Yield the connection of the current transaction, or a new one committed and closed on exit."""
        if self._transaction_conn is not None:
            yield self._transaction_conn
            return
        with self.get_conn() as conn:
            yield conn

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """Run every call made inside the ``with`` block in a single transaction.

        The transaction is committed when the block exits normally and rolled back when it raises.
        A nested ``transaction()`` opens a savepoint.
        """
        if self._transaction_conn is not None:
            with self._transaction_conn.transaction():
                yield
            return

        with self.get_conn() as conn:
            self._transaction_conn = conn
            try:
                with conn.transaction():
                    yield
            finally:
                self._transaction_conn = None

    def _run(self, cursor: psycopg.Cursor[Any], query: PgQuery, parameters: PgParameters) -> None:
        """Execute a query on a cursor and log its duration."""
        start_time = time.perf_counter()
        cursor.execute(cast("QueryNoTemplate", query), parameters)
        logger.debug(msg=f"Query executed in {time.perf_counter() - start_time:.2f}s")

    @staticmethod
    def _as_text(query: PgQuery, conn: psycopg.Connection[Any]) -> str:
        """Render a query as text, for logging."""
        return query if isinstance(query, str) else query.as_string(context=conn)

    # ------------------------------------------------------------------
    # Read operations
    # ------------------------------------------------------------------

    def fetch_one(self, query: PgQuery, parameters: PgParameters = None) -> dict[str, Any] | None:
        """Fetch a single row as a dictionary."""
        with self._connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            self._run(cursor=cur, query=query, parameters=parameters)
            if cur.description is None:
                raise ValueError("Query did not return a result set")
            return cur.fetchone()

    def fetch_all(self, query: PgQuery, parameters: PgParameters = None) -> list[dict[str, Any]]:
        """Fetch all rows as a list of dictionaries."""
        with self._connection() as conn, conn.cursor(row_factory=dict_row) as cur:
            self._run(cursor=cur, query=query, parameters=parameters)
            if cur.description is None:
                raise ValueError("Query did not return a result set")
            return cur.fetchall()

    def fetch_df(self, query: PgQuery, parameters: PgParameters = None) -> pd.DataFrame:
        """Fetch results as a pandas DataFrame."""
        with self._connection() as conn, conn.cursor(row_factory=tuple_row) as cur:
            logger.info(msg=f"Running statement:\n {self._as_text(query=query, conn=conn)}")
            self._run(cursor=cur, query=query, parameters=parameters)
            if cur.description is None:
                raise ValueError("Query did not return a result set")
            columns = [column.name for column in cur.description]
            rows = cur.fetchall()
        return _rows_to_dataframe(rows=rows, columns=columns)

    def fetch_table_columns(self, schema: str, table: str, sorted: bool = True) -> list[str]:
        """Fetch the column names of a table, without the columns that have a default or an identity."""
        rows = self.fetch_all(
            query="""
                SELECT isc.column_name
                FROM information_schema.columns isc
                WHERE
                    isc.table_schema = %s
                    AND isc.table_name = %s
                    AND isc.column_default IS NULL
                    AND isc.is_identity = 'NO'
                ORDER BY isc.column_name ASC;
            """,
            parameters=(schema, table),
        )
        cols = [row["column_name"] for row in rows]
        if sorted:
            cols.sort()
        return cols

    def fetch_table_pk(self, schema: str, table: str) -> list[str]:
        """Fetch the primary key columns of a table, in key order."""
        rows = self.fetch_all(
            query="""
                SELECT kcu.column_name
                FROM information_schema.table_constraints tc
                JOIN information_schema.key_column_usage kcu
                    ON tc.constraint_name = kcu.constraint_name
                        AND tc.constraint_schema = kcu.constraint_schema
                WHERE tc.table_schema = %s
                    AND tc.table_name = %s
                    AND tc.constraint_type = 'PRIMARY KEY'
                ORDER BY kcu.ordinal_position;
            """,
            parameters=(schema, table),
        )
        return [row["column_name"] for row in rows]

    # ------------------------------------------------------------------
    # Write operations
    # ------------------------------------------------------------------

    def execute(self, query: PgQuery, parameters: PgParameters = None) -> None:
        """Execute a query without returning results."""
        with self._connection() as conn, conn.cursor() as cur:
            logger.info(msg=f"Running statement:\n {self._as_text(query=query, conn=conn)}")
            self._run(cursor=cur, query=query, parameters=parameters)
            if cur.rowcount >= 0:
                logger.info(msg=f"Rows affected: {cur.rowcount}")

    def insert(self, table: str, data: dict[str, Any]) -> None:
        """Insert a single row into a table (``table`` or ``schema.table``)."""
        query = sql.SQL("INSERT INTO {table} ({columns}) VALUES ({values})").format(
            table=table_identifier(table),
            columns=column_list(data),
            values=sql.SQL(", ").join(sql.Placeholder() * len(data)),
        )
        self.execute(query=query, parameters=tuple(data.values()))

    def bulk_insert(self, table: str, data: list[dict[str, Any]]) -> None:
        """Insert multiple rows into a table (``table`` or ``schema.table``)."""
        if not data:
            return

        columns = list(data[0].keys())
        query = sql.SQL("INSERT INTO {table} ({columns}) VALUES ({values})").format(
            table=table_identifier(table),
            columns=column_list(columns),
            values=sql.SQL(", ").join(sql.Placeholder() * len(columns)),
        )
        values = [tuple(row[col] for col in columns) for row in data]

        start_time = time.perf_counter()
        with self._connection() as conn, conn.cursor() as cur:
            cur.executemany(query, values)
        logger.debug(msg=f"Bulk insert of {len(values)} rows executed in {time.perf_counter() - start_time:.2f}s")

    def update(self, table: str, data: dict[str, Any], where: dict[str, Any]) -> None:
        """Update the rows of a table (``table`` or ``schema.table``) matching every ``where`` condition."""
        if not where:
            raise ValueError("update() requires at least one where condition.")

        query = sql.SQL("UPDATE {table} SET {assignments} WHERE {conditions}").format(
            table=table_identifier(table),
            assignments=_assignments(columns=data, separator=", "),
            conditions=_assignments(columns=where, separator=" AND "),
        )
        self.execute(query=query, parameters=(*data.values(), *where.values()))

    def delete(self, table: str, where: dict[str, Any]) -> None:
        """Delete the rows of a table (``table`` or ``schema.table``) matching every ``where`` condition."""
        if not where:
            raise ValueError("delete() requires at least one where condition.")

        query = sql.SQL("DELETE FROM {table} WHERE {conditions}").format(
            table=table_identifier(table),
            conditions=_assignments(columns=where, separator=" AND "),
        )
        self.execute(query=query, parameters=tuple(where.values()))

    def copy_rows(self, table: str, columns: Sequence[str], rows: Iterable[Sequence[Any]]) -> int:
        """Bulk load rows with ``COPY ... FROM STDIN``, streamed from memory without an intermediate file.

        Values are adapted by psycopg like query parameters: ``None`` is loaded as NULL and
        text is escaped, so tabs, newlines and backslashes are preserved.

        Args:
            table: Target table, ``table`` or ``schema.table``.
            columns: Target column names, in the order of the values in each row.
            rows: Rows of Python values.

        Returns:
            Number of rows loaded.
        """
        query = sql.SQL("COPY {table} ({columns}) FROM STDIN").format(
            table=table_identifier(table),
            columns=column_list(columns),
        )

        start_time = time.perf_counter()
        with self._connection() as conn, conn.cursor() as cur:
            with cur.copy(query) as copy:
                for row in rows:
                    copy.write_row(row)
            row_count = cur.rowcount
        logger.info(msg=f"COPY of {row_count} rows into {table} executed in {time.perf_counter() - start_time:.2f}s")
        return row_count
