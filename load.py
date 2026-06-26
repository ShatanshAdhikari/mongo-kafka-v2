import glob
import os

import duckdb
import pandas as pd
from sqlalchemy import create_engine

from config import (
    BRONZE_DIR,
    DB_CONFIG,
    DUCKDB_PATH,
    GOLD_DIR,
    SNOWFLAKE_ACCOUNT,
    SNOWFLAKE_DATABASE,
    SNOWFLAKE_PASSWORD,
    SNOWFLAKE_SCHEMA,
    SNOWFLAKE_USER,
    SNOWFLAKE_WAREHOUSE,
    USE_SNOWFLAKE,
)

GOLD_TABLES = {
    "customer_metrics": "customer_metrics.parquet",
    "product_metrics":  "product_metrics.parquet",
    "monthly_sales":    "monthly_sales.parquet",
}


def load_duckdb() -> None:
    print("[LOAD] Loading Gold datasets into DuckDB...")
    con = duckdb.connect(DUCKDB_PATH)

    for table_name, filename in GOLD_TABLES.items():
        parquet_path = os.path.join(GOLD_DIR, filename)
        df = pd.read_parquet(parquet_path)

        con.execute(f"DROP TABLE IF EXISTS {table_name}")
        con.execute(f"CREATE TABLE {table_name} AS SELECT * FROM df")

        row_count = con.execute(f"SELECT COUNT(*) FROM {table_name}").fetchone()[0]
        print(f"  {table_name}: {row_count} rows loaded")

    con.close()
    print(f"[LOAD] DuckDB updated -> {DUCKDB_PATH}")


def load_postgres() -> None:
    print("[LOAD] Loading Gold datasets into PostgreSQL (for Metabase)...")
    c = DB_CONFIG
    engine = create_engine(
        f"postgresql+psycopg2://{c['user']}:{c['password']}@{c['host']}:{c['port']}/{c['dbname']}"
    )

    for table_name, filename in GOLD_TABLES.items():
        parquet_path = os.path.join(GOLD_DIR, filename)
        df = pd.read_parquet(parquet_path)
        df.to_sql(table_name, engine, if_exists="replace", index=False)
        print(f"  {table_name}: {len(df)} rows loaded")

    print("[LOAD] PostgreSQL gold tables updated.")


def load_snowflake() -> None:
    import snowflake.connector

    print("[LOAD] Loading Gold datasets into Snowflake...")
    conn = snowflake.connector.connect(
        account=SNOWFLAKE_ACCOUNT,
        user=SNOWFLAKE_USER,
        password=SNOWFLAKE_PASSWORD,
        warehouse=SNOWFLAKE_WAREHOUSE,
        database=SNOWFLAKE_DATABASE,
        schema=SNOWFLAKE_SCHEMA,
    )
    cursor = conn.cursor()

    for table_name, filename in GOLD_TABLES.items():
        parquet_path = os.path.join(GOLD_DIR, filename)
        cursor.execute(
            f"PUT file://{parquet_path} @~/{table_name}/ AUTO_COMPRESS=TRUE OVERWRITE=TRUE"
        )
        cursor.execute(f"TRUNCATE TABLE IF EXISTS {table_name}")
        cursor.execute(f"""
            COPY INTO {table_name}
            FROM @~/{table_name}/
            FILE_FORMAT = (TYPE = 'PARQUET')
            MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
            PURGE = TRUE
        """)
        print(f"  {table_name}: loaded into Snowflake")

    cursor.close()
    conn.close()
    print("[LOAD] Snowflake tables updated.")


def load_kafka_events() -> None:
    """Load all Bronze Parquet events into a single PostgreSQL table for Metabase."""
    print("[LOAD] Loading Kafka events into PostgreSQL...")
    files = glob.glob(os.path.join(BRONZE_DIR, "**", "*.parquet"), recursive=True)
    if not files:
        print("  No Bronze files found — skipping.")
        return

    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)

    # Keep only the columns useful for analysis in Metabase
    keep = ["event_id", "operation_type", "collection", "event_ts", "cluster_time",
            "full_document", "updated_fields", "document_key"]
    df = df[[c for c in keep if c in df.columns]]

    # Sort by time so Metabase shows events chronologically
    df = df.sort_values("cluster_time", ascending=True).reset_index(drop=True)

    c = DB_CONFIG
    engine = create_engine(
        f"postgresql+psycopg2://{c['user']}:{c['password']}@{c['host']}:{c['port']}/{c['dbname']}"
    )
    df.to_sql("kafka_events", engine, if_exists="replace", index=False)
    print(f"  kafka_events: {len(df)} rows loaded")
    print("[LOAD] Kafka events table updated.")


def run_load() -> None:
    load_duckdb()
    print()
    load_postgres()
    print()
    load_kafka_events()
    if USE_SNOWFLAKE:
        print()
        load_snowflake()


if __name__ == "__main__":
    run_load()
