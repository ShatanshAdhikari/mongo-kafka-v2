import glob
import json
import logging
import os

import pandas as pd

from etl.config import BRONZE_DIR, GOLD_DIR, SILVER_DIR
from etl.schema_handler import (
    apply_delete_markers,
    enforce_schema,
    flatten_document,
    normalize_document,
)

log = logging.getLogger(__name__)


# ─────────────────────────────────────────────────────────────────────
# BRONZE READING
# ─────────────────────────────────────────────────────────────────────

def read_bronze_events(collection: str, date_filter: str = None) -> pd.DataFrame:
    """
    Read all Bronze Parquet files for a collection.
    date_filter e.g. "2025-01-05" reads only that partition.
    Returns empty DataFrame if no files found.
    """
    if date_filter:
        pattern = os.path.join(BRONZE_DIR, collection, f"date={date_filter}", "*.parquet")
    else:
        pattern = os.path.join(BRONZE_DIR, collection, "**", "*.parquet")

    files = glob.glob(pattern, recursive=True)
    if not files:
        log.warning("No Bronze files found for collection '%s'", collection)
        return pd.DataFrame()

    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)


# ─────────────────────────────────────────────────────────────────────
# CORE EVENT RESOLUTION
# ─────────────────────────────────────────────────────────────────────

def resolve_latest_state(events_df: pd.DataFrame) -> pd.DataFrame:
    """
    Given a DataFrame of raw event envelopes (from Bronze), return a
    DataFrame of the latest document state per _id.

    Steps:
    1. Parse full_document JSON for non-delete events.
    2. For delete events, build a tombstone doc from document_key.
    3. Normalize BSON types and flatten nested fields.
    4. Sort by cluster_time ascending so groupby.last() picks newest.
    5. Group by _id and keep only the last (latest) event per document.
    """
    if events_df.empty:
        return pd.DataFrame()

    rows = []
    for _, ev in events_df.iterrows():
        op  = ev.get("operation_type", "")
        doc = None

        if op == "delete":
            try:
                key = json.loads(ev["document_key"])
                doc = {"_id": key.get("_id"), "_deleted": True, "event_ts": ev["event_ts"]}
            except (json.JSONDecodeError, TypeError):
                continue
        elif ev.get("full_document") is not None:
            try:
                doc = json.loads(ev["full_document"])
            except (json.JSONDecodeError, TypeError):
                continue
        else:
            continue

        doc = normalize_document(doc)
        doc = flatten_document(doc)
        doc["_cluster_time"]   = ev.get("cluster_time", 0)
        doc["_operation_type"] = op
        rows.append(doc)

    if not rows:
        return pd.DataFrame()

    df = pd.DataFrame(rows)
    df = df.sort_values("_cluster_time", ascending=True)

    if "_id" not in df.columns:
        return df

    df = df.groupby("_id", sort=False).last().reset_index()
    return df


# ─────────────────────────────────────────────────────────────────────
# SILVER — per-collection clean functions (event-based)
# ─────────────────────────────────────────────────────────────────────

def clean_customers_from_events() -> pd.DataFrame:
    events = read_bronze_events("customers")
    df = resolve_latest_state(events)
    if df.empty:
        return df

    # Remove deleted documents — Gold functions are frozen and have no _deleted filter
    if "_deleted" in df.columns:
        df = df[df["_deleted"] != True].copy()

    # address_city is produced by flatten_document({"address": {"city": ...}})
    if "address_city" in df.columns and "city" not in df.columns:
        df = df.rename(columns={"address_city": "city"})

    if "customer_id" in df.columns:
        df = df.drop(columns=["customer_id"])
    df = df.rename(columns={"_id": "customer_id"})
    df["customer_id"] = df["customer_id"].astype(str)

    df["email"]      = df["email"].astype(str).str.lower().str.strip()
    df["first_name"] = df["first_name"].astype(str).str.strip().str.title()
    df["last_name"]  = df["last_name"].astype(str).str.strip().str.title()
    df["city"]       = df.get("city", pd.Series(dtype=str)).fillna("Unknown").astype(str).str.strip().str.title()
    df["created_at"] = pd.to_datetime(df["created_at"], errors="coerce", utc=True)

    schema = ["customer_id", "first_name", "last_name", "email", "city", "created_at"]
    return enforce_schema(df, schema)[schema]


def clean_products_from_events() -> pd.DataFrame:
    events = read_bronze_events("products")
    df = resolve_latest_state(events)
    if df.empty:
        return df

    if "_deleted" in df.columns:
        df = df[df["_deleted"] != True].copy()

    if "product_id" in df.columns:
        df = df.drop(columns=["product_id"])
    df = df.rename(columns={"_id": "product_id"})
    df["product_id"] = df["product_id"].astype(str)
    df["product_name"] = df["product_name"].astype(str).str.strip()
    df["category"]     = df.get("category", pd.Series(dtype=str)).fillna("Uncategorized").astype(str).str.strip().str.title()
    df["price"]        = pd.to_numeric(df["price"], errors="coerce")
    df = df[df["price"] > 0]

    schema = ["product_id", "product_name", "category", "price"]
    return enforce_schema(df, schema)[schema]


def clean_orders_from_events() -> pd.DataFrame:
    events = read_bronze_events("orders")
    df = resolve_latest_state(events)
    if df.empty:
        return df

    if "_deleted" in df.columns:
        df = df[df["_deleted"] != True].copy()

    if "order_id" in df.columns:
        df = df.drop(columns=["order_id"])
    df = df.rename(columns={"_id": "order_id"})
    df["order_id"]    = df["order_id"].astype(str)
    df["customer_id"] = df["customer_id"].astype(str)
    df["order_date"]   = pd.to_datetime(df["order_date"], errors="coerce", utc=True)
    df["total_amount"] = pd.to_numeric(df["total_amount"], errors="coerce").fillna(0)
    df = df[df["total_amount"] >= 0]

    schema = ["order_id", "customer_id", "order_date", "total_amount"]
    return enforce_schema(df, schema)[schema]


def clean_order_items_from_events() -> pd.DataFrame:
    events = read_bronze_events("order_items")
    df = resolve_latest_state(events)
    if df.empty:
        return df

    if "_deleted" in df.columns:
        df = df[df["_deleted"] != True].copy()

    if "order_item_id" in df.columns:
        df = df.drop(columns=["order_item_id"])
    df = df.rename(columns={"_id": "order_item_id"})
    df["order_item_id"] = df["order_item_id"].astype(str)
    df["order_id"]      = df["order_id"].astype(str)
    df["product_id"]    = df["product_id"].astype(str)
    df["quantity"]   = pd.to_numeric(df["quantity"],   errors="coerce").fillna(0).astype(int)
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce").fillna(0)
    df = df[(df["quantity"] > 0) & (df["unit_price"] > 0)]
    df["line_total"] = df["quantity"] * df["unit_price"]

    schema = ["order_item_id", "order_id", "product_id", "quantity", "unit_price", "line_total"]
    return enforce_schema(df, schema)[schema]


def clean_payments_from_events() -> pd.DataFrame:
    events = read_bronze_events("payments")
    df = resolve_latest_state(events)
    if df.empty:
        return df

    if "_deleted" in df.columns:
        df = df[df["_deleted"] != True].copy()

    if "payment_id" in df.columns:
        df = df.drop(columns=["payment_id"])
    df = df.rename(columns={"_id": "payment_id"})
    df["payment_id"] = df["payment_id"].astype(str)
    df["order_id"]   = df["order_id"].astype(str)
    df["payment_method"] = df.get("payment_method", pd.Series(dtype=str)).fillna("Unknown").astype(str).str.strip().str.title()
    df["payment_amount"] = pd.to_numeric(df["payment_amount"], errors="coerce").fillna(0)
    df["payment_date"]   = pd.to_datetime(df["payment_date"], errors="coerce", utc=True)

    schema = ["payment_id", "order_id", "payment_method", "payment_amount", "payment_date"]
    return enforce_schema(df, schema)[schema]


def run_silver() -> None:
    print("[TRANSFORM] Building Silver layer...")
    os.makedirs(SILVER_DIR, exist_ok=True)

    tasks = {
        "customers_clean":   clean_customers_from_events,
        "products_clean":    clean_products_from_events,
        "orders_clean":      clean_orders_from_events,
        "order_items_clean": clean_order_items_from_events,
        "payments_clean":    clean_payments_from_events,
    }

    for name, fn in tasks.items():
        df = fn()
        out = os.path.join(SILVER_DIR, f"{name}.parquet")
        df.to_parquet(out, index=False)
        print(f"  {name}.parquet -> {len(df)} rows")

    print("[TRANSFORM] Silver layer complete.")


# ─────────────────────────────────────────────────────────────────────
# GOLD — frozen aggregation functions (do not modify)
# ─────────────────────────────────────────────────────────────────────

def build_customer_metrics():
    orders    = pd.read_parquet(os.path.join(SILVER_DIR, "orders_clean.parquet"))
    customers = pd.read_parquet(os.path.join(SILVER_DIR, "customers_clean.parquet"))

    metrics = (
        orders.groupby("customer_id")
        .agg(
            total_orders=("order_id", "count"),
            total_revenue=("total_amount", "sum"),
        )
        .reset_index()
    )
    metrics["avg_order_value"] = (metrics["total_revenue"] / metrics["total_orders"]).round(2)
    metrics["total_revenue"]   = metrics["total_revenue"].round(2)

    metrics = metrics.merge(
        customers[["customer_id", "first_name", "last_name", "city"]],
        on="customer_id", how="left"
    )
    return metrics


def build_product_metrics():
    order_items = pd.read_parquet(os.path.join(SILVER_DIR, "order_items_clean.parquet"))
    products    = pd.read_parquet(os.path.join(SILVER_DIR, "products_clean.parquet"))

    metrics = (
        order_items.groupby("product_id")
        .agg(
            units_sold=("quantity", "sum"),
            revenue=("line_total", "sum"),
        )
        .reset_index()
    )
    metrics["revenue"] = metrics["revenue"].round(2)

    metrics = metrics.merge(
        products[["product_id", "product_name", "category", "price"]],
        on="product_id", how="left"
    )
    metrics = metrics.sort_values("revenue", ascending=False)
    return metrics


def build_monthly_sales():
    orders = pd.read_parquet(os.path.join(SILVER_DIR, "orders_clean.parquet"))

    orders["year_month"] = orders["order_date"].dt.to_period("M").astype(str)

    monthly = (
        orders.groupby("year_month")
        .agg(
            monthly_orders=("order_id", "count"),
            monthly_revenue=("total_amount", "sum"),
        )
        .reset_index()
        .sort_values("year_month")
    )
    monthly["monthly_revenue"] = monthly["monthly_revenue"].round(2)
    monthly["revenue_growth"]  = monthly["monthly_revenue"].pct_change().mul(100).round(2)
    return monthly


def run_gold() -> None:
    print("[TRANSFORM] Building Gold layer...")
    os.makedirs(GOLD_DIR, exist_ok=True)

    datasets = {
        "customer_metrics": build_customer_metrics,
        "product_metrics":  build_product_metrics,
        "monthly_sales":    build_monthly_sales,
    }

    for name, fn in datasets.items():
        df = fn()
        out = os.path.join(GOLD_DIR, f"{name}.parquet")
        df.to_parquet(out, index=False)
        print(f"  {name}.parquet -> {len(df)} rows")

    print("[TRANSFORM] Gold layer complete.")


def run_transform() -> None:
    run_silver()
    print()
    run_gold()


if __name__ == "__main__":
    run_transform()
