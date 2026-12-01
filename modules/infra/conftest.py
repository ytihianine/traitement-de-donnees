"""PostgreSQL fixtures for the infra integration tests.

The tests that use these fixtures run against a real PostgreSQL server, configured with:
TEST_PG_HOST (required), TEST_PG_PORT, TEST_PG_DBNAME, TEST_PG_USER, TEST_PG_PASSWORD.
They are skipped when TEST_PG_HOST is not set.
"""

import os
import uuid
from collections.abc import Iterator
from typing import Any
from urllib.parse import quote

import psycopg
import pytest
from psycopg import sql

from modules.infra.database.postgres import PgAdapter


@pytest.fixture(scope="session")
def pg_params() -> dict[str, Any]:
    """Connection parameters of the test PostgreSQL server."""
    host = os.environ.get("TEST_PG_HOST")
    if not host:
        pytest.skip("TEST_PG_HOST is not set: no PostgreSQL server to test against.")
    return {
        "host": host,
        "port": int(os.environ.get("TEST_PG_PORT", "5432")),
        "dbname": os.environ.get("TEST_PG_DBNAME", "postgres"),
        "user": os.environ.get("TEST_PG_USER", "postgres"),
        "password": os.environ.get("TEST_PG_PASSWORD", ""),
    }


@pytest.fixture
def pg_schema(pg_params: dict[str, Any]) -> Iterator[str]:
    """A schema created for one test and dropped afterwards."""
    schema = f"test_infra_{uuid.uuid4().hex[:8]}"
    with psycopg.connect(**pg_params, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    yield schema
    with psycopg.connect(**pg_params, autocommit=True) as conn:
        conn.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


@pytest.fixture
def pg_db(pg_params: dict[str, Any]) -> PgAdapter:
    """PgAdapter in local mode on the test server."""
    return PgAdapter(**pg_params)


@pytest.fixture
def airflow_pg_conn_id(pg_params: dict[str, Any], monkeypatch: pytest.MonkeyPatch) -> str:
    """ID of an Airflow connection to the test server, declared through an AIRFLOW_CONN_ variable."""
    conn_id = "pg_infra_test"
    p = pg_params
    uri = f"postgresql://{quote(p['user'])}:{quote(p['password'])}@{p['host']}:{p['port']}/{quote(p['dbname'])}"
    monkeypatch.setenv(f"AIRFLOW_CONN_{conn_id.upper()}", uri)
    return conn_id
