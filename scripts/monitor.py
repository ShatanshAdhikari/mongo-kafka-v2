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
from etl.config import DB_CONFIG, PG_SCHEMA


def get_conn():
    c = DB_CONFIG
    conn = psycopg2.connect(
        host=c["host"], port=c["port"],
        dbname=c["dbname"], user=c["user"], password=c["password"],
    )
    # Default search path to V2 schema so unqualified table names resolve correctly
    with conn.cursor() as cur:
        cur.execute(f"SET search_path TO {PG_SCHEMA}, public")
    conn.commit()
    return conn


def show_row_counts(cur):
    tables = [
        "customers", "products", "orders", "order_items", "payments",
        "customer_metrics", "product_metrics", "monthly_sales",
        "products_vectors", "customers_vectors", "kafka_events",
    ]
    print(f"\n-- Table row counts (schema: {PG_SCHEMA}) ----------")
    for t in tables:
        cur.execute(f"SELECT COUNT(*) FROM {PG_SCHEMA}.{t}")
        count = cur.fetchone()[0]
        print(f"  {t:<25} {count:>6} rows")


def show_recent_events(cur):
    print("\n-- Last 5 Kafka events --------------------------")
    cur.execute(f"""
        SELECT collection, operation_type, event_ts
        FROM {PG_SCHEMA}.kafka_events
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
        FROM {PG_SCHEMA}.products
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
        FROM {PG_SCHEMA}.products_vectors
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
        FROM {PG_SCHEMA}.products_vectors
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
