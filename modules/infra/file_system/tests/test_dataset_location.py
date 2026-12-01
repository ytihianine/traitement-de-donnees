import datetime as dt

import numpy as np
import pandas as pd
from psycopg import sql

from modules.infra.database.postgres import PgAdapter
from modules.infra.file_system.dataset_location import DbDatasetLocationProvider


def test_db_provider_write_then_read_round_trip(airflow_pg_conn_id: str, pg_db: PgAdapter, pg_schema: str) -> None:
    pg_db.execute(
        sql.SQL("CREATE TABLE {} (code int, amount numeric, label text, created_at timestamp)").format(
            sql.Identifier(pg_schema, "dataset")
        )
    )
    source = pd.DataFrame(
        {
            # Integer values stored as floats by pandas, loaded into an integer column.
            "code": [77480.0, np.nan, 3.0],
            "amount": [1.5, 2.25, np.nan],
            # Values the former TSV export corrupted or turned into NULL.
            "label": ["tab\there", "NULL", None],
            "created_at": [dt.datetime(2024, 1, 2, 3, 4, 5), pd.NaT, dt.datetime(2024, 6, 1)],
        }
    )
    provider = DbDatasetLocationProvider(conn_id=airflow_pg_conn_id)
    location = f"{pg_schema}.dataset"

    provider.write(content=source.to_parquet(), location=location)
    loaded = provider.read(location=location, read_options={})

    assert loaded["code"].tolist()[0] == 77480
    assert pd.isna(loaded["code"].tolist()[1])
    assert loaded["amount"].tolist()[:2] == [1.5, 2.25]
    assert loaded["label"].tolist()[:2] == ["tab\there", "NULL"]
    assert pd.isna(loaded["label"].tolist()[2])
    assert loaded["created_at"].tolist()[0] == pd.Timestamp("2024-01-02 03:04:05")
    assert pd.isna(loaded["created_at"].tolist()[1])
