"""
All NoSQL → SQL transformation helpers.
Zero Kafka / MongoDB dependencies — pure Python + pandas.
"""
import json
import logging

import pandas as pd

log = logging.getLogger(__name__)


def flatten_document(doc: dict, parent_key: str = "", sep: str = "_") -> dict:
    """
    Recursively flatten nested dicts.
    Arrays are JSON-encoded as strings (not expanded into rows here).
    """
    items: dict = {}
    for k, v in doc.items():
        new_key = f"{parent_key}{sep}{k}" if parent_key else k
        if isinstance(v, dict):
            items.update(flatten_document(v, new_key, sep))
        elif isinstance(v, list):
            items[new_key] = json.dumps(v)
        else:
            items[new_key] = v
    return items


def normalize_bson_value(value):
    """Convert BSON extended JSON wrappers to Python native types."""
    if not isinstance(value, dict):
        return value
    if "$oid" in value:
        return str(value["$oid"])
    if "$date" in value:
        return pd.to_datetime(value["$date"], utc=True)
    if "$numberDecimal" in value:
        return float(value["$numberDecimal"])
    if "$numberLong" in value:
        return int(value["$numberLong"])
    if "$timestamp" in value:
        return value["$timestamp"]["t"]
    return value


def normalize_document(doc: dict) -> dict:
    """Recursively apply normalize_bson_value to every value in a document."""
    result: dict = {}
    for k, v in doc.items():
        if isinstance(v, dict):
            converted = normalize_bson_value(v)
            result[k] = normalize_document(converted) if isinstance(converted, dict) else converted
        elif isinstance(v, list):
            result[k] = [
                normalize_document(i) if isinstance(i, dict) else normalize_bson_value(i)
                for i in v
            ]
        else:
            result[k] = normalize_bson_value(v)
    return result


def explode_array_column(df: pd.DataFrame, array_col: str, prefix: str = "") -> pd.DataFrame:
    """Explode a column of JSON-encoded lists into one row per element."""
    df = df.copy()
    df[array_col] = df[array_col].apply(
        lambda x: json.loads(x) if isinstance(x, str) else x
    )
    df = df.explode(array_col).reset_index(drop=True)

    elements = df[array_col].dropna()
    if not elements.empty and elements.apply(lambda x: isinstance(x, dict)).all():
        normalized = pd.json_normalize(df[array_col].tolist())
        if prefix:
            normalized.columns = [f"{prefix}_{c}" for c in normalized.columns]
        df = df.drop(columns=[array_col]).reset_index(drop=True)
        df = pd.concat([df, normalized], axis=1)
    return df


def enforce_schema(
    df: pd.DataFrame,
    expected_columns: list,
    dtypes: dict = None,
) -> pd.DataFrame:
    """
    Add missing expected columns as NA and reorder so expected columns
    come first, followed by any extra columns present in the data.
    """
    for col in expected_columns:
        if col not in df.columns:
            df[col] = pd.NA
    extras = [c for c in df.columns if c not in expected_columns]
    df = df[expected_columns + extras]
    if dtypes:
        for col, dtype in dtypes.items():
            if col in df.columns:
                try:
                    df[col] = df[col].astype(dtype)
                except (ValueError, TypeError):
                    log.warning("Could not coerce column %s to %s", col, dtype)
    return df


def coerce_column_to_consistent_type(series: pd.Series) -> pd.Series:
    """
    Handle polymorphic types — returns numeric series if >80% of values
    are numeric, otherwise coerces the whole series to string.
    """
    numeric = pd.to_numeric(series, errors="coerce")
    if numeric.notna().sum() > len(series) * 0.8:
        return numeric
    return series.astype(str)


def apply_delete_markers(
    df: pd.DataFrame,
    deletes_df: pd.DataFrame,
    id_col: str = "_id",
) -> pd.DataFrame:
    """Soft-delete rows matching delete events (sets _deleted=True, _deleted_at=ts)."""
    if deletes_df.empty:
        return df
    df = df.copy()
    if "_deleted" not in df.columns:
        df["_deleted"] = False
    if "_deleted_at" not in df.columns:
        df["_deleted_at"] = pd.NaT
    for _, row in deletes_df.iterrows():
        mask = df[id_col] == row[id_col]
        df.loc[mask, "_deleted"] = True
        df.loc[mask, "_deleted_at"] = row.get("event_ts")
    return df
