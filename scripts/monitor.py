"""
Pipeline monitor — run any time to see current data state and pgvector performance.

Usage:
    python scripts/monitor.py              # row counts + latest events
    python scripts/monitor.py --search "wireless headphones"  # semantic search demo
"""
import os
import sys
import argparse
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import psycopg2
from etl.config import DB_CONFIG, PG_SCHEMA_SILVER, PG_SCHEMA_GOLD, PG_SCHEMA_CDC


def get_conn():
    c = DB_CONFIG
    conn = psycopg2.connect(
        host=c["host"], port=c["port"],
        dbname=c["dbname"], user=c["user"], password=c["password"],
    )
    return conn


def show_row_counts(cur):
    tables_by_schema = [
        (PG_SCHEMA_SILVER, "customers"),
        (PG_SCHEMA_SILVER, "products"),
        (PG_SCHEMA_SILVER, "orders"),
        (PG_SCHEMA_SILVER, "order_items"),
        (PG_SCHEMA_SILVER, "payments"),
        (PG_SCHEMA_SILVER, "products_vectors"),
        (PG_SCHEMA_SILVER, "customers_vectors"),
        (PG_SCHEMA_GOLD,   "customer_metrics"),
        (PG_SCHEMA_GOLD,   "product_metrics"),
        (PG_SCHEMA_GOLD,   "monthly_sales"),
        (PG_SCHEMA_CDC,    "kafka_events"),
    ]
    print("\n-- Table row counts ------------------------------------------")
    for schema, table in tables_by_schema:
        cur.execute(f"SELECT COUNT(*) FROM {schema}.{table}")
        count = cur.fetchone()[0]
        print(f"  [{schema:<6}] {table:<25} {count:>6} rows")


def show_recent_events(cur):
    print("\n-- Last 5 Kafka events --------------------------")
    cur.execute(f"""
        SELECT collection, operation_type, event_ts
        FROM {PG_SCHEMA_CDC}.kafka_events
        ORDER BY cluster_time DESC
        LIMIT 5
    """)
    rows = cur.fetchall()
    if not rows:
        print("  No events yet.")
        return
    for collection, op, ts in rows:
        print(f"  [{op:8}] {collection:<15} @ {ts}")


def show_recent_product_changes(cur):
    print("\n-- Latest products in Silver ---------------------")
    cur.execute(f"""
        SELECT product_id, product_name, category, price
        FROM {PG_SCHEMA_SILVER}.products
        ORDER BY product_id DESC
        LIMIT 5
    """)
    for row in cur.fetchall():
        print(f"  id={row[0]}  {row[1]:<30} {row[2]:<15} ${row[3]:.2f}")


def semantic_search(cur, query: str):
    from sentence_transformers import SentenceTransformer
    print(f"\n-- Semantic search: '{query}' --------------------")

    model = SentenceTransformer("all-MiniLM-L6-v2")
    embedding = model.encode(query).tolist()

    explain_sql = f"""
        EXPLAIN ANALYZE
        SELECT product_id, product_name, category, price,
               1 - (embedding <=> %s::vector) AS similarity
        FROM {PG_SCHEMA_SILVER}.products_vectors
        ORDER BY embedding <=> %s::vector
        LIMIT 5
    """
    cur.execute(explain_sql, (embedding, embedding))
    plan = cur.fetchall()
    print("\n  Query plan (shows whether HNSW index is used):")
    for row in plan:
        print(f"    {row[0]}")

    search_sql = f"""
        SELECT product_name, category, price,
               round((1 - (embedding <=> %s::vector))::numeric, 4) AS similarity
        FROM {PG_SCHEMA_SILVER}.products_vectors
        ORDER BY embedding <=> %s::vector
        LIMIT 5
    """
    cur.execute(search_sql, (embedding, embedding))
    print("\n  Top matches:")
    for name, cat, price, sim in cur.fetchall():
        print(f"    {sim:.4f}  {name:<35} {cat:<15} ${price:.2f}")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--search", type=str, default="", help="Semantic product search query")
    args = parser.parse_args()

    conn = get_conn()
    with conn.cursor() as cur:
        show_row_counts(cur)
        show_recent_events(cur)
        show_recent_product_changes(cur)
        if args.search:
            semantic_search(cur, args.search)
    conn.close()


if __name__ == "__main__":
    main()
