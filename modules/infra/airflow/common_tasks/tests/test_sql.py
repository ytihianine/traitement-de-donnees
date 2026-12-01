import uuid
from collections.abc import Iterator
from typing import Any

import psycopg
import pytest
from psycopg import sql

from modules.domain.pipeline.model import LoadStrategy
from modules.infra.airflow.common_tasks.sql import (
    _create_append_copy_query,
    _create_full_load_copy_query,
    _create_incremental_copy_query,
    _generate_copy_query,
)
from modules.infra.database.postgres import PgAdapter

PROD = sql.Identifier("prod", "items")
TMP = sql.Identifier("tmp", "items")

# ------------------------------------------------------------------
# Generated SQL
# ------------------------------------------------------------------


def test_append_query_quotes_identifiers() -> None:
    query = _create_append_copy_query(prod_table=PROD, tmp_table=TMP, col_list=["id", "order"])

    assert query.as_string() == 'INSERT INTO "prod"."items" ("id", "order") SELECT "id", "order" FROM "tmp"."items";'


def test_full_load_query_quotes_identifiers() -> None:
    query = _create_full_load_copy_query(prod_table=PROD, tmp_table=TMP, col_list=["id", "order"])

    assert query.as_string() == (
        'DELETE FROM "prod"."items"; '
        'INSERT INTO "prod"."items" ("id", "order") SELECT "id", "order" FROM "tmp"."items";'
    )


def test_incremental_query_quotes_identifiers() -> None:
    query = _create_incremental_copy_query(
        prod_table=PROD, tmp_table=TMP, col_list=["id", "order"], pk_cols=["id"], merge_delete=True
    ).as_string()

    assert 'MERGE INTO "prod"."items" tbl_target' in query
    assert 'USING "tmp"."items" tbl_source ON (tbl_source."id" = tbl_target."id")' in query
    assert 'UPDATE SET "order" = tbl_source."order"' in query
    assert 'INSERT ("id", "order")' in query
    assert 'VALUES (tbl_source."id", tbl_source."order")' in query
    assert "WHEN NOT MATCHED BY SOURCE THEN" in query


# ------------------------------------------------------------------
# Load strategies against PostgreSQL (skipped without TEST_PG_HOST)
# ------------------------------------------------------------------


@pytest.fixture
def tmp_schema(pg_params: dict[str, Any]) -> Iterator[str]:
    schema = f"test_infra_tmp_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(**pg_params, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    yield schema
    with psycopg.connect(**pg_params, autocommit=True) as conn:
        conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


@pytest.mark.parametrize(
    ("load_strategy", "merge_delete", "expected"),
    [
        (LoadStrategy.APPEND, False, [(1, "a"), (2, "b"), (2, "b2"), (3, "c")]),
        (LoadStrategy.FULL_LOAD, False, [(2, "b2"), (3, "c")]),
        (LoadStrategy.INCREMENTAL, False, [(1, "a"), (2, "b2"), (3, "c")]),
        (LoadStrategy.INCREMENTAL, True, [(2, "b2"), (3, "c")]),
    ],
)
def test_copy_query_applies_load_strategy(
    pg_db: PgAdapter,
    pg_schema: str,
    tmp_schema: str,
    load_strategy: LoadStrategy,
    merge_delete: bool,
    expected: list[tuple[int, str]],
) -> None:
    # APPEND needs a table without primary key to accept the duplicated id.
    pk = "" if load_strategy == LoadStrategy.APPEND else " PRIMARY KEY"
    for schema in (pg_schema, tmp_schema):
        pg_db.execute(
            sql.SQL('CREATE TABLE {} (id int{pk}, "order" text)').format(
                sql.Identifier(schema, "items"), pk=sql.SQL(pk)
            )
        )
    pg_db.copy_rows(table=f"{pg_schema}.items", columns=["id", "order"], rows=[(1, "a"), (2, "b")])
    pg_db.copy_rows(table=f"{tmp_schema}.items", columns=["id", "order"], rows=[(2, "b2"), (3, "c")])

    query = _generate_copy_query(
        tbl_name="items",
        load_strategy=load_strategy,
        db_handler=pg_db,
        prod_schema=pg_schema,
        tmp_schema=tmp_schema,
        merge_delete=merge_delete,
    )
    with pg_db.transaction():
        pg_db.execute(query=query)

    rows = pg_db.fetch_all(
        sql.SQL('SELECT id, "order" FROM {} ORDER BY id, "order"').format(sql.Identifier(pg_schema, "items"))
    )
    assert [(row["id"], row["order"]) for row in rows] == expected
