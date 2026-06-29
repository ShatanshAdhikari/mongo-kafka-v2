import json
import pandas as pd
import pytest
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from etl.schema_handler import (
    flatten_document,
    normalize_bson_value,
    normalize_document,
    enforce_schema,
    apply_delete_markers,
)


def test_flatten_simple_nested():
    doc = {"address": {"city": "New York", "zip": "10001"}, "name": "Alice"}
    result = flatten_document(doc)
    assert result["address_city"] == "New York"
    assert result["address_zip"]  == "10001"
    assert result["name"]         == "Alice"
    assert "address" not in result


def test_flatten_array_as_json():
    doc = {"tags": ["vip", "newsletter"]}
    result = flatten_document(doc)
    assert isinstance(result["tags"], str)
    assert json.loads(result["tags"]) == ["vip", "newsletter"]


def test_flatten_deep_nesting():
    doc = {"a": {"b": {"c": 42}}}
    result = flatten_document(doc)
    assert result["a_b_c"] == 42


def test_normalize_objectid():
    assert normalize_bson_value({"$oid": "64b1234abc"}) == "64b1234abc"


def test_normalize_date():
    result = normalize_bson_value({"$date": "2025-01-01T00:00:00Z"})
    assert hasattr(result, "year")
    assert result.year == 2025


def test_normalize_decimal():
    assert normalize_bson_value({"$numberDecimal": "9.99"}) == pytest.approx(9.99)


def test_normalize_long():
    assert normalize_bson_value({"$numberLong": "1234567"}) == 1234567


def test_normalize_timestamp():
    result = normalize_bson_value({"$timestamp": {"t": 1700000000, "i": 1}})
    assert result == 1700000000


def test_normalize_passthrough():
    assert normalize_bson_value("hello") == "hello"
    assert normalize_bson_value(42)      == 42


def test_enforce_schema_adds_missing():
    df = pd.DataFrame([{"a": 1}])
    result = enforce_schema(df, ["a", "b", "c"])
    assert "b" in result.columns
    assert "c" in result.columns
    assert pd.isna(result["b"].iloc[0])


def test_enforce_schema_reorders():
    df = pd.DataFrame([{"z": 9, "a": 1, "b": 2}])
    result = enforce_schema(df, ["a", "b"])
    assert list(result.columns[:2]) == ["a", "b"]


def test_apply_delete_markers_sets_flag():
    df = pd.DataFrame([
        {"_id": 1, "name": "Alice"},
        {"_id": 2, "name": "Bob"},
    ])
    deletes = pd.DataFrame([{"_id": 1, "event_ts": "2025-01-05T10:00:00"}])
    result = apply_delete_markers(df, deletes)

    assert result.loc[result["_id"] == 1, "_deleted"].iloc[0] == True
    assert result.loc[result["_id"] == 2, "_deleted"].iloc[0] == False


def test_apply_delete_markers_empty_deletes():
    df = pd.DataFrame([{"_id": 1, "name": "Alice"}])
    result = apply_delete_markers(df, pd.DataFrame())
    assert "_deleted" not in result.columns or result["_deleted"].iloc[0] == False
