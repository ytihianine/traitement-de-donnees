import datetime as dt
from typing import Any

import psycopg
import pytest
from psycopg import sql

from modules.infra.database.postgres import PgAdapter, column_list, table_identifier

# ------------------------------------------------------------------
# Without a database
# ------------------------------------------------------------------


def test_table_identifier_quotes_each_part() -> None:
    assert table_identifier("my_schema.My Table").as_string() == '"my_schema"."My Table"'
    assert table_identifier("my_table").as_string() == '"my_table"'


def test_column_list_quotes_each_column() -> None:
    assert column_list(["id", "order", 'a"b']).as_string() == '"id", "order", "a""b"'


def test_init_requires_exactly_one_mode() -> None:
    with pytest.raises(ValueError, match="not both"):
        PgAdapter(connection_id="db", host="localhost")
    with pytest.raises(ValueError, match="Provide either"):
        PgAdapter()


def test_local_connection_uses_airflow_keys() -> None:
    db = PgAdapter(host="h", port=5433, dbname="d", user="u", password="p")
    assert db.connection == {"host": "h", "port": 5433, "schema": "d", "login": "u", "password": "p"}
    assert db.get_uri() == "postgresql://u:****@h:5433/d"  # trufflehog:ignore (masked placeholder URI)


# ------------------------------------------------------------------
# Against PostgreSQL (skipped without TEST_PG_HOST)
# ------------------------------------------------------------------


def _create_table(db: PgAdapter, schema: str, table: str = "items") -> str:
    """Create a table whose column names need quoting. Return its qualified name."""
    db.execute(
        sql.SQL('CREATE TABLE {} (id int PRIMARY KEY, "order" text, "Value" numeric)').format(
            sql.Identifier(schema, table)
        )
    )
    return f"{schema}.{table}"


def _count(params: dict[str, Any], table: str) -> int:
    """Count rows from a separate connection, to see only committed data."""
    with psycopg.connect(**params) as conn:
        row = conn.execute(sql.SQL("SELECT count(*) FROM {}").format(table_identifier(table))).fetchone()
    assert row is not None
    return row[0]


def test_fetch_one_and_fetch_all_return_dicts(pg_db: PgAdapter) -> None:
    query = "SELECT * FROM (VALUES (1, 'a'), (2, 'b')) t(id, label) WHERE id >= %(min_id)s ORDER BY id"

    assert pg_db.fetch_all(query, {"min_id": 1}) == [{"id": 1, "label": "a"}, {"id": 2, "label": "b"}]
    assert pg_db.fetch_one(query, {"min_id": 2}) == {"id": 2, "label": "b"}
    assert pg_db.fetch_one(query, {"min_id": 3}) is None


def test_fetch_raises_when_query_returns_no_result_set(pg_db: PgAdapter) -> None:
    with pytest.raises(ValueError, match="did not return a result set"):
        pg_db.fetch_all("DO $$ BEGIN END $$")


def test_fetch_df_builds_frame_like_read_sql(pg_db: PgAdapter) -> None:
    df = pg_db.fetch_df(
        sql.SQL("SELECT 1.5::numeric AS amount, %s::timestamptz AS created_at, {} AS label").format(sql.Literal("x")),
        (dt.datetime(2024, 7, 1, 14, 0, tzinfo=dt.UTC),),
    )

    assert df["amount"].dtype == "float64"
    assert str(df["created_at"].dt.tz) == "UTC"
    assert df["created_at"].dt.hour.tolist() == [14]
    assert df.loc[0, "label"] == "x"


def test_fetch_df_keeps_columns_of_empty_result(pg_db: PgAdapter) -> None:
    df = pg_db.fetch_df("SELECT 1 AS a, 'x' AS b WHERE false")

    assert df.empty
    assert list(df.columns) == ["a", "b"]


def test_fetch_table_columns_and_pk(pg_db: PgAdapter, pg_schema: str) -> None:
    _create_table(db=pg_db, schema=pg_schema)

    assert pg_db.fetch_table_columns(schema=pg_schema, table="items") == ["Value", "id", "order"]
    assert pg_db.fetch_table_pk(schema=pg_schema, table="items") == ["id"]


def test_write_helpers_quote_table_and_column_names(pg_db: PgAdapter, pg_schema: str) -> None:
    table = _create_table(db=pg_db, schema=pg_schema)

    pg_db.insert(table=table, data={"id": 1, "order": "first", "Value": 10})
    pg_db.bulk_insert(
        table=table,
        data=[{"id": 2, "order": "second", "Value": 20}, {"id": 3, "order": "third", "Value": None}],
    )
    pg_db.update(table=table, data={"Value": 30}, where={"order": "third"})
    pg_db.delete(table=table, where={"id": 1})

    rows = pg_db.fetch_all(sql.SQL('SELECT id, "order", "Value" FROM {} ORDER BY id').format(table_identifier(table)))
    assert rows == [{"id": 2, "order": "second", "Value": 20}, {"id": 3, "order": "third", "Value": 30}]


def test_update_and_delete_require_a_where_condition(pg_db: PgAdapter) -> None:
    with pytest.raises(ValueError, match="where"):
        pg_db.update(table="t", data={"a": 1}, where={})
    with pytest.raises(ValueError, match="where"):
        pg_db.delete(table="t", where={})


def test_transaction_commits_all_calls_at_the_end(pg_db: PgAdapter, pg_schema: str, pg_params: dict[str, Any]) -> None:
    table = _create_table(db=pg_db, schema=pg_schema)

    with pg_db.transaction():
        pg_db.insert(table=table, data={"id": 1})
        pg_db.copy_rows(table=table, columns=["id"], rows=[(2,), (3,)])
        assert pg_db.fetch_one(sql.SQL("SELECT count(*) AS n FROM {}").format(table_identifier(table))) == {"n": 3}
        assert _count(params=pg_params, table=table) == 0

    assert _count(params=pg_params, table=table) == 3


def test_transaction_rolls_back_every_call_when_the_block_raises(
    pg_db: PgAdapter, pg_schema: str, pg_params: dict[str, Any]
) -> None:
    table = _create_table(db=pg_db, schema=pg_schema)

    with pytest.raises(psycopg.errors.UniqueViolation), pg_db.transaction():
        pg_db.insert(table=table, data={"id": 1})
        pg_db.copy_rows(table=table, columns=["id"], rows=[(2,)])
        pg_db.insert(table=table, data={"id": 1})

    assert _count(params=pg_params, table=table) == 0
    # The adapter is usable again after the rollback.
    pg_db.insert(table=table, data={"id": 1})
    assert _count(params=pg_params, table=table) == 1


def test_nested_transaction_rolls_back_to_its_savepoint(
    pg_db: PgAdapter, pg_schema: str, pg_params: dict[str, Any]
) -> None:
    table = _create_table(db=pg_db, schema=pg_schema)

    with pg_db.transaction():
        pg_db.insert(table=table, data={"id": 1})
        with pytest.raises(RuntimeError), pg_db.transaction():
            pg_db.insert(table=table, data={"id": 2})
            raise RuntimeError("inner failure")
        pg_db.insert(table=table, data={"id": 3})

    ids = pg_db.fetch_all(sql.SQL("SELECT id FROM {} ORDER BY id").format(table_identifier(table)))
    assert ids == [{"id": 1}, {"id": 3}]


def test_copy_rows_loads_values_unchanged(pg_db: PgAdapter, pg_schema: str) -> None:
    table = _create_table(db=pg_db, schema=pg_schema)
    rows = [
        (1, "tab\there", 1.5),
        (2, "back\\slash\nnew line", None),
        (3, "NULL", 0),
        (4, None, None),
    ]

    count = pg_db.copy_rows(table=table, columns=["id", "order", "Value"], rows=iter(rows))

    assert count == 4
    loaded = pg_db.fetch_all(sql.SQL('SELECT "order", "Value" FROM {} ORDER BY id').format(table_identifier(table)))
    assert [row["order"] for row in loaded] == ["tab\there", "back\\slash\nnew line", "NULL", None]
    assert [row["Value"] for row in loaded] == [1.5, None, 0, None]


def test_composed_multi_statement_query_runs_in_one_call(pg_db: PgAdapter, pg_schema: str) -> None:
    table = table_identifier(_create_table(db=pg_db, schema=pg_schema))

    pg_db.execute(
        sql.SQL("INSERT INTO {t} (id) VALUES (1); DELETE FROM {t}; INSERT INTO {t} (id) VALUES (2);").format(t=table)
    )

    assert pg_db.fetch_all(sql.SQL("SELECT id FROM {}").format(table)) == [{"id": 2}]


def test_airflow_mode_opens_psycopg3_connections(airflow_pg_conn_id: str, pg_schema: str) -> None:
    db = PgAdapter(connection_id=airflow_pg_conn_id)

    conn = db.get_conn()
    try:
        assert isinstance(conn, psycopg.Connection)
    finally:
        conn.close()

    table = _create_table(db=db, schema=pg_schema)
    with db.transaction():
        db.copy_rows(table=table, columns=["id"], rows=[(1,), (2,)])
    assert db.fetch_df(sql.SQL("SELECT id FROM {} ORDER BY id").format(table_identifier(table)))["id"].tolist() == [
        1,
        2,
    ]
