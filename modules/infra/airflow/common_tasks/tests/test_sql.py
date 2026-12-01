import pytest
from psycopg import sql

from modules.domain.pipeline.model import LoadStrategy
from modules.infra.airflow.common_tasks.sql import (
    _create_append_copy_query,
    _create_full_load_copy_query,
    _create_incremental_copy_query,
    _generate_copy_query,
)
from modules.infra.database.base import DBInterface

PROD = sql.Identifier("prod", "items")
TMP = sql.Identifier("tmp", "items")
COLUMNS = ["id", "order"]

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
# Query chosen for each load strategy
# ------------------------------------------------------------------


def _unused(*args: object, **kwargs: object) -> None:
    raise AssertionError("_generate_copy_query only reads the table columns and primary key")


class ProdItemsCatalog(DBInterface):
    """Database that only describes prod.items: columns id and order, primary key id."""

    def fetch_table_columns(self, schema: str, table: str, **kwargs: object) -> list[str]:
        assert (schema, table) == ("prod", "items")
        return COLUMNS

    def fetch_table_pk(self, schema: str, table: str) -> list[str]:
        assert (schema, table) == ("prod", "items")
        return ["id"]

    connection = get_uri = get_conn = execute = fetch_one = fetch_all = fetch_df = _unused
    insert = bulk_insert = update = delete = transaction = copy_rows = _unused


@pytest.mark.parametrize(
    ("load_strategy", "merge_delete", "expected"),
    [
        (LoadStrategy.APPEND, False, _create_append_copy_query(prod_table=PROD, tmp_table=TMP, col_list=COLUMNS)),
        (LoadStrategy.FULL_LOAD, False, _create_full_load_copy_query(prod_table=PROD, tmp_table=TMP, col_list=COLUMNS)),
        (
            LoadStrategy.INCREMENTAL,
            False,
            _create_incremental_copy_query(prod_table=PROD, tmp_table=TMP, col_list=COLUMNS, pk_cols=["id"]),
        ),
        (
            LoadStrategy.INCREMENTAL,
            True,
            _create_incremental_copy_query(
                prod_table=PROD, tmp_table=TMP, col_list=COLUMNS, pk_cols=["id"], merge_delete=True
            ),
        ),
    ],
)
def test_copy_query_follows_load_strategy(
    load_strategy: LoadStrategy, merge_delete: bool, expected: sql.Composed
) -> None:
    query = _generate_copy_query(
        tbl_name="items",
        load_strategy=load_strategy,
        db_handler=ProdItemsCatalog(),
        prod_schema="prod",
        tmp_schema="tmp",
        merge_delete=merge_delete,
    )

    assert query.as_string() == expected.as_string()
