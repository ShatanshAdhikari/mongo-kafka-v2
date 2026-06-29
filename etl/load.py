import glob
import os

import duckdb
import pandas as pd
from sqlalchemy import create_engine

from sqlalchemy import text

from etl.config import (
    BRONZE_DIR,
    DB_CONFIG,
    DUCKDB_PATH,
    EMBEDDING_MODEL,
    GOLD_DIR,
    PG_SCHEMA_CDC,
    PG_SCHEMA_GOLD,
    PG_SCHEMA_SILVER,
    PG_VECTOR_DIM,
    SILVER_DIR,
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

SILVER_TABLES = {
    "customers":   "customers_clean.parquet",
    "products":    "products_clean.parquet",
    "orders":      "orders_clean.parquet",
    "order_items": "order_items_clean.parquet",
    "payments":    "payments_clean.parquet",
}

_sentence_model = None  # cached SentenceTransformer; avoids reloading 90MB on each run_load() call


def _ensure_schemas(engine) -> None:
    with engine.begin() as conn:
        for schema in (PG_SCHEMA_SILVER, PG_SCHEMA_GOLD, PG_SCHEMA_CDC):
            conn.execute(text(f"CREATE SCHEMA IF NOT EXISTS {schema}"))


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


def _upsert_table(df: pd.DataFrame, table_name: str, schema: str, engine) -> None:
    """DELETE then INSERT — uses ROW EXCLUSIVE only, never conflicts with dashboard SELECT queries."""
    with engine.begin() as conn:
        exists = conn.execute(text(
            "SELECT 1 FROM information_schema.tables WHERE table_schema=:s AND table_name=:t"
        ), {"s": schema, "t": table_name}).fetchone()
        if exists:
            conn.execute(text(f'DELETE FROM {schema}."{table_name}"'))
    df.to_sql(table_name, engine, schema=schema, if_exists="append", index=False)


def load_postgres() -> None:
    print(f"[LOAD] Loading Gold datasets into PostgreSQL (schema: {PG_SCHEMA_GOLD})...")
    c = DB_CONFIG
    engine = create_engine(
        f"postgresql+psycopg2://{c['user']}:{c['password']}@{c['host']}:{c['port']}/{c['dbname']}"
    )
    _ensure_schemas(engine)

    for table_name, filename in GOLD_TABLES.items():
        parquet_path = os.path.join(GOLD_DIR, filename)
        df = pd.read_parquet(parquet_path)
        _upsert_table(df, table_name, PG_SCHEMA_GOLD, engine)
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


def load_postgres_silver() -> None:
    print(f"[LOAD] Loading Silver datasets into PostgreSQL (schema: {PG_SCHEMA_SILVER})...")
    c = DB_CONFIG
    engine = create_engine(
        f"postgresql+psycopg2://{c['user']}:{c['password']}@{c['host']}:{c['port']}/{c['dbname']}"
    )
    _ensure_schemas(engine)

    for table_name, filename in SILVER_TABLES.items():
        parquet_path = os.path.join(SILVER_DIR, filename)
        if not os.path.exists(parquet_path):
            print(f"  {table_name}: parquet not found — skipping")
            continue
        df = pd.read_parquet(parquet_path)
        _upsert_table(df, table_name, PG_SCHEMA_SILVER, engine)
        print(f"  {table_name}: {len(df)} rows loaded")
    print("[LOAD] PostgreSQL silver tables updated.")


def _setup_vector_schema(cur) -> None:
    """Idempotent DDL: pgvector extension, vector tables, and HNSW cosine indexes."""
    cur.execute("CREATE EXTENSION IF NOT EXISTS vector")
    cur.execute(f"CREATE SCHEMA IF NOT EXISTS {PG_SCHEMA_SILVER}")
    cur.execute(f"SET search_path TO {PG_SCHEMA_SILVER}, public")

    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS products_vectors (
            product_id   TEXT PRIMARY KEY,
            product_name TEXT,
            category     TEXT,
            price        NUMERIC,
            embedding    vector({PG_VECTOR_DIM})
        )
    """)
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_products_vectors_hnsw
        ON products_vectors USING hnsw (embedding vector_cosine_ops)
    """)

    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS customers_vectors (
            customer_id TEXT PRIMARY KEY,
            full_name   TEXT,
            email       TEXT,
            city        TEXT,
            embedding   vector({PG_VECTOR_DIM})
        )
    """)
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_customers_vectors_hnsw
        ON customers_vectors USING hnsw (embedding vector_cosine_ops)
    """)


def load_postgres_vectors() -> None:
    """
    Generate sentence embeddings for products and customers, then upsert into
    pgvector tables. Admin search uses cosine distance:
        SELECT ... FROM products_vectors ORDER BY embedding <=> %s::vector LIMIT 10
    """
    import psycopg2
    from psycopg2.extras import execute_values
    from pgvector.psycopg2 import register_vector
    from sentence_transformers import SentenceTransformer

    global _sentence_model
    print("[LOAD] Generating embeddings and loading pgvector tables...")

    products_path  = os.path.join(SILVER_DIR, "products_clean.parquet")
    customers_path = os.path.join(SILVER_DIR, "customers_clean.parquet")

    if not os.path.exists(products_path) and not os.path.exists(customers_path):
        print("  No Silver data found — skipping vector load.")
        return

    products  = pd.read_parquet(products_path)  if os.path.exists(products_path)  else pd.DataFrame()
    customers = pd.read_parquet(customers_path) if os.path.exists(customers_path) else pd.DataFrame()

    if _sentence_model is None:
        print(f"  Loading embedding model: {EMBEDDING_MODEL} ...")
        _sentence_model = SentenceTransformer(EMBEDDING_MODEL)
    model = _sentence_model

    product_embeddings  = None
    customer_embeddings = None

    if not products.empty:
        products["_embed_text"] = (
            products["product_name"].fillna("").astype(str) + " "
            + products["category"].fillna("").astype(str) + " "
            + products["price"].fillna(0).astype(str)
        )
        product_embeddings = model.encode(
            products["_embed_text"].tolist(), batch_size=64, show_progress_bar=False
        )

    if not customers.empty:
        customers["_embed_text"] = (
            customers["first_name"].fillna("").astype(str) + " "
            + customers["last_name"].fillna("").astype(str) + " "
            + customers["email"].fillna("").astype(str) + " "
            + customers["city"].fillna("").astype(str)
        )
        customer_embeddings = model.encode(
            customers["_embed_text"].tolist(), batch_size=64, show_progress_bar=False
        )

    c = DB_CONFIG
    conn = psycopg2.connect(
        host=c["host"], port=c["port"],
        dbname=c["dbname"], user=c["user"], password=c["password"],
    )

    # Extension must exist before register_vector can look up the OID
    with conn:
        with conn.cursor() as cur:
            cur.execute("CREATE EXTENSION IF NOT EXISTS vector")
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {PG_SCHEMA_SILVER}")

    register_vector(conn)

    with conn:
        with conn.cursor() as cur:
            _setup_vector_schema(cur)

            if not products.empty and product_embeddings is not None:
                execute_values(
                    cur,
                    """
                    INSERT INTO products_vectors
                        (product_id, product_name, category, price, embedding)
                    VALUES %s
                    ON CONFLICT (product_id) DO UPDATE SET
                        product_name = EXCLUDED.product_name,
                        category     = EXCLUDED.category,
                        price        = EXCLUDED.price,
                        embedding    = EXCLUDED.embedding
                    """,
                    [
                        (
                            str(row.product_id),
                            row.product_name,
                            row.category,
                            float(row.price) if pd.notna(row.price) else None,
                            emb,
                        )
                        for row, emb in zip(products.itertuples(index=False), product_embeddings)
                    ],
                )
                print(f"  products_vectors: {len(products)} rows upserted")

            if not customers.empty and customer_embeddings is not None:
                execute_values(
                    cur,
                    """
                    INSERT INTO customers_vectors
                        (customer_id, full_name, email, city, embedding)
                    VALUES %s
                    ON CONFLICT (customer_id) DO UPDATE SET
                        full_name = EXCLUDED.full_name,
                        email     = EXCLUDED.email,
                        city      = EXCLUDED.city,
                        embedding = EXCLUDED.embedding
                    """,
                    [
                        (
                            str(row.customer_id),
                            f"{row.first_name} {row.last_name}",
                            row.email,
                            row.city,
                            emb,
                        )
                        for row, emb in zip(customers.itertuples(index=False), customer_embeddings)
                    ],
                )
                print(f"  customers_vectors: {len(customers)} rows upserted")

    conn.close()
    print("[LOAD] pgvector tables updated.")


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
    _ensure_schemas(engine)
    _upsert_table(df, "kafka_events", PG_SCHEMA_CDC, engine)
    print(f"  kafka_events: {len(df)} rows loaded")
    print("[LOAD] Kafka events table updated.")


def run_load() -> None:
    load_duckdb()
    print()
    load_postgres()
    print()
    load_postgres_silver()
    print()
    load_postgres_vectors()
    print()
    load_kafka_events()
    if USE_SNOWFLAKE:
        print()
        load_snowflake()


if __name__ == "__main__":
    run_load()
