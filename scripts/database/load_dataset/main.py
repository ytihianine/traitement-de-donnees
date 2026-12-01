import os

import pandas as pd
import psycopg
from modules.constants import custom_logger
from modules.generic_processing.structures import are_lists_egal
from psycopg import sql
from scripts.settings import get_settings

settings = get_settings()

# FIXED VARIABLES
TSV_FILE_PATH = settings.load_dataset.tsv_file_path

# USER VARIABLES
FILE_PATH = settings.load_dataset.file_path
DB_ID_COLNAME = settings.load_dataset.db_id_colname
SCHEMA = settings.load_dataset.db_schema
TABLE_NAME = settings.load_dataset.table_name
IMPORT_TIMESTAMP = settings.load_dataset.import_timestamp
SNAPSHOT_ID = settings.load_dataset.snapshot_id

pg_conn = psycopg.connect(
    host=settings.db.host,
    port=settings.db.port,
    dbname=settings.db.name,
    user=settings.db.user,
    password=settings.db.password,
)
pg_cur = pg_conn.cursor()

# get table columns sorted and remove ID columns
pg_cur.execute(
    query="""
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s
        AND table_name = %s
        AND column_name != %s
        ORDER BY column_name
    """,
    params=(SCHEMA, TABLE_NAME, DB_ID_COLNAME),
)
db_columns = [row[0] for row in pg_cur.fetchall()]
custom_logger.info(msg=f"Database columns sorted: {db_columns}")

# read data
df = pd.read_parquet(path=FILE_PATH)

# Add metadata columns
df["import_timestamp"] = pd.to_datetime(IMPORT_TIMESTAMP)
df["import_date"] = pd.to_datetime(IMPORT_TIMESTAMP)
df["snapshot_id"] = SNAPSHOT_ID

# Drop ID columns and sort colnames
df = df.drop(columns=[DB_ID_COLNAME], errors="ignore")
df_columns = sorted(df.columns)
df = df[df_columns]
custom_logger.info(msg=f"Dataframe columns sorted: {df_columns}")

# export file to csv using "\" as sep
df.to_csv(path_or_buf=TSV_FILE_PATH, sep="\t", index=False)

# Copy expert to db
if not are_lists_egal(list_A=list(df.columns), list_B=db_columns):
    raise ValueError("Erreur")

copy_query = sql.SQL("""
    COPY {table} ({columns})
    FROM STDIN WITH (
        FORMAT CSV,
        DELIMITER E'\t',
        HEADER TRUE,
        NULL 'NULL'
    );
""").format(
    table=sql.Identifier(SCHEMA, TABLE_NAME),
    columns=sql.SQL(", ").join(sql.Identifier(column) for column in db_columns),
)
with open(file=TSV_FILE_PATH, mode="rb") as f, pg_cur.copy(copy_query) as copy:
    while data := f.read(1024 * 1024):
        copy.write(data)

pg_conn.commit()
pg_conn.close()

# delete tmp file
os.remove(path=TSV_FILE_PATH)
