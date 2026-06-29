import json
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from etl.consumer import parse_kafka_message


def _encode(obj: dict) -> bytes:
    return json.dumps(obj).encode("utf-8")


INSERT_EVENT = {
    "_id": {"_data": "resume-token-abc"},
    "operationType": "insert",
    "clusterTime": {"$timestamp": {"t": 1700000000, "i": 1}},
    "ns": {"db": "sales_db", "coll": "customers"},
    "documentKey": {"_id": 1},
    "fullDocument": {
        "_id": 1,
        "first_name": "Alice",
        "email": "alice@example.com",
        "address": {"city": "New York"},
    },
}

UPDATE_EVENT = {
    "_id": {"_data": "resume-token-def"},
    "operationType": "update",
    "clusterTime": {"$timestamp": {"t": 1700000001, "i": 1}},
    "ns": {"db": "sales_db", "coll": "customers"},
    "documentKey": {"_id": 1},
    "fullDocument": {
        "_id": 1,
        "first_name": "Alice",
        "email": "alice-new@example.com",
        "address": {"city": "New York"},
    },
    "updateDescription": {
        "updatedFields": {"email": "alice-new@example.com"},
        "removedFields": [],
    },
}

DELETE_EVENT = {
    "_id": {"_data": "resume-token-ghi"},
    "operationType": "delete",
    "clusterTime": {"$timestamp": {"t": 1700000002, "i": 1}},
    "ns": {"db": "sales_db", "coll": "customers"},
    "documentKey": {"_id": 1},
}


def test_parse_insert_event():
    result = parse_kafka_message(_encode(INSERT_EVENT))
    assert result is not None
    assert result["operation_type"] == "insert"
    assert result["collection"]     == "customers"
    assert result["event_id"]       == "resume-token-abc"
    assert result["cluster_time"]   == 1700000000
    assert result["full_document"]  is not None
    assert result["document_key"]   is not None


def test_parse_update_event():
    result = parse_kafka_message(_encode(UPDATE_EVENT))
    assert result is not None
    assert result["operation_type"] == "update"
    assert result["updated_fields"] is not None
    updated = json.loads(result["updated_fields"])
    assert updated["email"] == "alice-new@example.com"


def test_parse_delete_event():
    result = parse_kafka_message(_encode(DELETE_EVENT))
    assert result is not None
    assert result["operation_type"] == "delete"
    assert result["full_document"]  is None
    key = json.loads(result["document_key"])
    assert key["_id"] == 1


def test_parse_invalid_json():
    result = parse_kafka_message(b"not valid json{{")
    assert result is None


def test_parse_drop_event_returns_none():
    drop_event = {"operationType": "drop", "ns": {"db": "sales_db", "coll": "customers"}}
    result = parse_kafka_message(_encode(drop_event))
    assert result is None


def test_parse_invalidate_event_returns_none():
    inv_event = {"operationType": "invalidate"}
    result = parse_kafka_message(_encode(inv_event))
    assert result is None
