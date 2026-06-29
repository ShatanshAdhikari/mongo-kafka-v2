"""
Reads all 5 tables from PostgreSQL sales_db and inserts them into
MongoDB sales_db as documents.

- Uses the PostgreSQL integer ID as MongoDB _id so IDs stay consistent.
- Customers: city is moved into a nested address sub-document.
- All other collections: flat documents mirroring the SQL schema.

Run once after `docker compose up -d` and replica-set init.
"""
import os
import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from decimal import Decimal

import pandas as pd
from sqlalchemy import create_engine
from pymongo import MongoClient

from etl.config import DB_CONFIG, MONGO_URI, MONGO_DB, COLLECTIONS

# PostgreSQL column that becomes MongoDB _id for each collection
ID_COLUMNS = {
    "customers":   "customer_id",
    "products":    "product_id",
    "orders":      "order_id",
    "order_items": "order_item_id",
    "payments":    "payment_id",
}


def get_pg_engine():
    c = DB_CONFIG
    return create_engine(
        f"postgresql+psycopg2://{c['user']}:{c['password']}@{c['host']}:{c['port']}/{c['dbname']}"
    )


def row_to_doc(row: dict, id_col: str) -> dict:
    doc = {}
    for k, v in row.items():
        if isinstance(v, Decimal):
            doc[k] = float(v)
        elif hasattr(v, "isoformat"):       # datetime / date / Timestamp
            doc[k] = v.isoformat()
        else:
            doc[k] = v
    doc["_id"] = doc.pop(id_col)            # use PG integer ID as Mongo _id; remove original
    return doc


def nest_customer(doc: dict) -> dict:
    """Move city into address sub-document; add empty tags list."""
    city = doc.pop("city", None)
    doc["address"] = {"city": city}
    doc["tags"] = []
    return doc


def seed_collection(mongo_db, name: str, docs: list) -> None:
    col = mongo_db[name]
    col.drop()
    if docs:
        col.insert_many(docs, ordered=False)
    print(f"  {name}: {len(docs)} documents inserted")


def main():
    print("[SEED] Connecting to PostgreSQL...")
    engine = get_pg_engine()

    print("[SEED] Connecting to MongoDB...")
    # directConnection bypasses replica-set topology discovery so the host
    # machine doesn't try to resolve the internal Docker hostname 'mongo'.
    client = MongoClient("mongodb://localhost:27017/?directConnection=true")
    mongo_db = client[MONGO_DB]

    for table in COLLECTIONS:
        df = pd.read_sql(f"SELECT * FROM {table}", engine)
        df.columns = df.columns.str.lower()
        id_col = ID_COLUMNS[table]

        docs = [row_to_doc(row, id_col) for row in df.to_dict(orient="records")]

        if table == "customers":
            docs = [nest_customer(d) for d in docs]

        seed_collection(mongo_db, table, docs)

    client.close()
    print("[SEED] MongoDB seeded successfully.")


if __name__ == "__main__":
    main()
