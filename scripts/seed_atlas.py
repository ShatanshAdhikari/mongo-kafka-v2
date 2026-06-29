"""
Atlas-compatible seed script.

Reads all 5 Silver Parquet files and inserts them into MongoDB Atlas sales_db.
No PostgreSQL dependency — uses the existing data_lake/silver/ files directly.

- Uses MONGO_URI from .env (mongodb+srv://...)
- Customers: city is moved into a nested address sub-document.
- Drops Silver-internal columns (_deleted, _deleted_at) before inserting.
- Uses the domain ID column as MongoDB _id so IDs stay consistent.
"""
import os
import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd
from pymongo import MongoClient

from etl.config import COLLECTIONS, MONGO_DB, MONGO_URI, SILVER_DIR

SILVER_FILES = {
    "customers":   "customers_clean.parquet",
    "products":    "products_clean.parquet",
    "orders":      "orders_clean.parquet",
    "order_items": "order_items_clean.parquet",
    "payments":    "payments_clean.parquet",
}

ID_COLUMNS = {
    "customers":   "customer_id",
    "products":    "product_id",
    "orders":      "order_id",
    "order_items": "order_item_id",
    "payments":    "payment_id",
}

INTERNAL_COLS = {"_deleted", "_deleted_at"}


def df_to_docs(df: pd.DataFrame, id_col: str) -> list[dict]:
    df = df.drop(columns=[c for c in INTERNAL_COLS if c in df.columns])
    df = df.rename(columns={id_col: "_id"})
    docs = []
    for row in df.to_dict(orient="records"):
        doc = {k: (None if pd.isna(v) else v) for k, v in row.items()}
        docs.append(doc)
    return docs


def nest_customer(doc: dict) -> dict:
    city = doc.pop("city", None)
    doc["address"] = {"city": city}
    doc.setdefault("tags", [])
    return doc


def seed_collection(mongo_db, name: str, docs: list) -> None:
    col = mongo_db[name]
    col.drop()
    if docs:
        col.insert_many(docs, ordered=False)
    print(f"  {name}: {len(docs)} documents inserted")


def main():
    print("[SEED] Connecting to MongoDB Atlas...")
    client = MongoClient(MONGO_URI)
    client.admin.command("ping")
    print("[SEED] Atlas connection OK.")
    mongo_db = client[MONGO_DB]

    for collection in COLLECTIONS:
        parquet_path = os.path.join(SILVER_DIR, SILVER_FILES[collection])
        if not os.path.exists(parquet_path):
            print(f"  {collection}: Silver file not found — skipping")
            continue

        df = pd.read_parquet(parquet_path)
        id_col = ID_COLUMNS[collection]
        docs = df_to_docs(df, id_col)

        if collection == "customers":
            docs = [nest_customer(d) for d in docs]

        seed_collection(mongo_db, collection, docs)

    client.close()
    print("[SEED] MongoDB Atlas seeded successfully.")


if __name__ == "__main__":
    main()
