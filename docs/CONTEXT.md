# CONTEXT.md — MongoDB + Kafka ELT Pipeline

This file is the authoritative context for Claude Code when working on this project.
Read it fully before writing any code or making any decisions.

---

## What This Project Is

An event-driven ELT pipeline that:
1. Captures real-time changes from **MongoDB** via **Kafka** (CDC)
2. Lands raw events in a **Bronze** Parquet data lake (partitioned by collection + date)
3. Resolves, cleans, and flattens events into **Silver** Parquet
4. Aggregates Silver into **Gold** Parquet (business metrics)
5. Loads Gold into **DuckDB** and **PostgreSQL** for **Metabase** dashboards
6. Optionally loads Gold into **Snowflake** (controlled by `USE_SNOWFLAKE` env var)

This is an extension of a completed batch pipeline (PostgreSQL → Bronze/Silver/Gold → DuckDB → Metabase).
The Gold layer structure and Metabase dashboards do not change.

---

## What Is Already Built (Do Not Rewrite)

| File | Status | What It Does |
|---|---|---|
| `config.py` | EXISTS — enhance only | DB credentials, paths. Add Mongo/Kafka/Snowflake vars |
| `extract.py` | EXISTS — keep as-is | Batch PostgreSQL pull. Not used in streaming mode |
| `transform.py` | EXISTS — enhance only | Bronze→Silver→Gold. Gold functions are final — do not touch them |
| `load.py` | EXISTS — enhance only | Loads Gold to DuckDB + PostgreSQL. Add Snowflake path |
| `main.py` | EXISTS — enhance only | Orchestrator. Add `--batch`, `--streaming`, `--transform-only`, `--timeout` flags |
| `run_pipeline.bat` | EXISTS — update only | Add `MONGO_URI`, `KAFKA_BROKERS`, `USE_SNOWFLAKE` env vars |
| `sql/` | EXISTS — do not touch | PostgreSQL schema and seed scripts |
| `analytics.duckdb` | EXISTS — do not recreate | DuckDB database with 3 Gold tables |
| `data_lake/silver/` | EXISTS — same format | `*_clean.parquet` files — same output schema required |
| `data_lake/gold/` | EXISTS — same format | `customer_metrics`, `product_metrics`, `monthly_sales` parquet |

**Gold aggregation functions in `transform.py` are frozen:**
`build_customer_metrics()`, `build_product_metrics()`, `build_monthly_sales()` — do not modify.

---

## What Needs to Be Built (New Files)

| File | Status | Purpose |
|---|---|---|
| `docker-compose.yml` | CREATE | MongoDB + ZooKeeper + Kafka + Kafka Connect |
| `connector_config.json` | CREATE | MongoDB Kafka Source Connector registration |
| `seed_mongo.py` | CREATE | Populate MongoDB with 5 collections (mirrors sql/02_sample_data.sql) |
| `consumer.py` | CREATE | Kafka consumer → Bronze writer |
| `schema_handler.py` | CREATE | All NoSQL→SQL transformation helpers |
| `checkpoints.py` | CREATE | Persist Kafka offsets + MongoDB resume tokens to disk |
| `tests/test_schema_handler.py` | CREATE | Unit tests for schema_handler (no Docker needed) |
| `tests/test_consumer.py` | CREATE | Unit tests for parse_kafka_message() |
| `tests/test_integration.py` | CREATE | Full pipeline round-trip test (Docker required) |

---

## Architecture

```
MongoDB sales_db (replica set, port 27017)
    │ Change Streams
    ▼
MongoDB Kafka Connector (Kafka Connect, port 8083)
    │ Topics: mongo.sales_db.{customers,products,orders,order_items,payments}
    ▼
Kafka Broker (port 9092)
    │
    ▼
consumer.py
    │ Writes to: data_lake/bronze/{collection}/date={YYYY-MM-DD}/events_{ts}.parquet
    ▼
transform.py (enhanced)
    │ read_bronze_events() → resolve_latest_state() → clean_*_from_events() → Silver
    │ Silver → build_customer_metrics() / build_product_metrics() / build_monthly_sales() → Gold
    ▼
load.py (enhanced)
    ├── load_duckdb()     → analytics.duckdb
    ├── load_postgres()   → PostgreSQL gold tables → Metabase
    └── load_snowflake()  → Snowflake (if USE_SNOWFLAKE=true)
```

---

## Environment Variables

All credentials come from environment variables. Never hardcode them.

```
PG_PASSWORD          existing — PostgreSQL password
MONGO_URI            mongodb://localhost:27017/?replicaSet=rs0
KAFKA_BROKERS        localhost:9092
USE_SNOWFLAKE        false (set to true to activate Snowflake load)
SNOWFLAKE_ACCOUNT    (optional)
SNOWFLAKE_USER       (optional)
SNOWFLAKE_PASSWORD   (optional)
SNOWFLAKE_WAREHOUSE  COMPUTE_WH
SNOWFLAKE_DATABASE   SALES_DW
SNOWFLAKE_SCHEMA     GOLD
```

---

## Docker Infrastructure

### docker-compose.yml — 4 services

```yaml
mongo:7.0          port 27017  command: --replSet rs0 --bind_ip_all
cp-zookeeper:7.6.0 port 2181
cp-kafka:7.6.0     port 9092
cp-kafka-connect:7.6.0  port 8083  (installs mongodb/kafka-connector:1.13.0 at startup)
```

### MongoDB replica set init (one-time, run after first `docker compose up -d`)
```bash
docker exec -it mongo mongosh --eval \
  "rs.initiate({_id:'rs0', members:[{_id:0, host:'localhost:27017'}]})"
```
Verify: prompt becomes `rs0 [direct: primary]`

### Kafka Connector — connector_config.json
```json
{
  "name": "mongo-sales-source",
  "config": {
    "connector.class": "com.mongodb.kafka.connect.MongoSourceConnector",
    "connection.uri": "mongodb://mongo:27017/?replicaSet=rs0",
    "database": "sales_db",
    "collection": "",
    "topic.prefix": "mongo",
    "change.stream.full.document": "updateLookup",
    "publish.full.document.only": "false",
    "output.format.value": "json",
    "output.json.formatter": "com.mongodb.kafka.connect.source.json.formatter.SimplifiedJson",
    "startup.mode": "latest",
    "errors.tolerance": "all",
    "errors.log.enable": "true"
  }
}
```

**`change.stream.full.document: updateLookup` is mandatory.** Without it, update events only
contain the changed fields (delta), not the full document. This setting makes every event type
(insert/update/replace) carry the full current document, so all three can be handled identically.

---

## config.py — Additions Required

Add these constants below the existing ones:

```python
import os

# MongoDB
MONGO_URI   = os.getenv("MONGO_URI", "mongodb://localhost:27017/?replicaSet=rs0")
MONGO_DB    = "sales_db"
COLLECTIONS = ["customers", "products", "orders", "order_items", "payments"]

# Kafka
KAFKA_BROKERS           = os.getenv("KAFKA_BROKERS", "localhost:9092")
KAFKA_GROUP_ID          = "elt-pipeline-consumers"
KAFKA_TOPICS            = [f"mongo.{MONGO_DB}.{c}" for c in COLLECTIONS]
KAFKA_AUTO_OFFSET_RESET = "earliest"

# Checkpoints
CHECKPOINT_DIR    = os.path.join(BASE_DIR, "checkpoints")
OFFSET_FILE       = os.path.join(CHECKPOINT_DIR, "kafka_offsets.json")
RESUME_TOKEN_FILE = os.path.join(CHECKPOINT_DIR, "mongo_resume_tokens.json")

# Snowflake (optional)
SNOWFLAKE_ACCOUNT   = os.getenv("SNOWFLAKE_ACCOUNT", "")
SNOWFLAKE_USER      = os.getenv("SNOWFLAKE_USER", "")
SNOWFLAKE_PASSWORD  = os.getenv("SNOWFLAKE_PASSWORD", "")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SNOWFLAKE_DATABASE  = os.getenv("SNOWFLAKE_DATABASE", "SALES_DW")
SNOWFLAKE_SCHEMA    = os.getenv("SNOWFLAKE_SCHEMA", "GOLD")
USE_SNOWFLAKE       = os.getenv("USE_SNOWFLAKE", "false").lower() == "true"
```

---

## checkpoints.py — Full Spec

Persists consumer state to disk so the pipeline can resume after a crash.

```python
# Functions to implement:

def save_kafka_offsets(offsets: dict[str, dict[int, int]]) -> None:
    # offsets = {"mongo.sales_db.customers": {0: 142, 1: 89}}
    # Write to OFFSET_FILE as JSON

def load_kafka_offsets() -> dict[str, dict[int, int]]:
    # Read from OFFSET_FILE, return {} if file missing

def save_resume_token(collection: str, token: dict) -> None:
    # token = event["_id"] from MongoDB change stream
    # Merge into RESUME_TOKEN_FILE (load existing, update key, save)

def load_resume_tokens() -> dict[str, dict]:
    # Read RESUME_TOKEN_FILE, return {} if missing

def get_resume_token(collection: str) -> dict | None:
    # Return token for collection, or None
```

---

## consumer.py — Full Spec

The Kafka consumer. Reads events from all 5 topics, normalizes them, buffers them in memory,
and flushes to Bronze Parquet on a schedule.

### Bronze file path convention
```
data_lake/bronze/{collection}/date={YYYY-MM-DD}/events_{unix_timestamp}.parquet
```
The unix timestamp in the filename prevents concurrent writes from overwriting each other.

### Normalized event dict (output of parse_kafka_message)
Every raw Kafka message must be converted to exactly this flat dict:
```python
{
    "event_id":        str,   # event["_id"]["_data"] — MongoDB resume token
    "operation_type":  str,   # "insert" | "update" | "replace" | "delete" | "invalidate"
    "cluster_time":    int,   # event["clusterTime"]["$timestamp"]["t"] — seconds
    "event_ts":        str,   # ISO 8601 UTC datetime string
    "document_key":    str,   # json.dumps(event["documentKey"])
    "full_document":   str | None,  # json.dumps(event["fullDocument"]) — None for deletes
    "updated_fields":  str | None,  # json.dumps(updateDescription.updatedFields) — update only
    "removed_fields":  str | None,  # json.dumps(updateDescription.removedFields) — update only
    "collection":      str,   # event["ns"]["coll"]
}
```

### Consumer configuration rules
- `enable_auto_commit=False` — always. Manual commit only.
- `partition_assignment_strategy=["cooperative-sticky"]` — always.
- `consumer_timeout_ms=5000` — poll returns after 5s with no messages.
- Flush buffer when: 100 events accumulated OR 10 seconds elapsed.
- Commit Kafka offset AFTER `flush_to_bronze()` returns successfully.
- Call `save_kafka_offsets()` after every commit.

### Run modes
```
python consumer.py              # continuous (runs until Ctrl+C)
python consumer.py --batch      # runs for 60s then exits
python consumer.py --batch --timeout 120   # runs for 120s then exits
```

---

## schema_handler.py — Full Spec

All NoSQL→SQL transformation logic. Zero Kafka/MongoDB dependencies — pure Python + pandas.

### flatten_document(doc, parent_key="", sep="_") -> dict
Recursively flattens nested dicts. Arrays are JSON-encoded as strings (not flattened).
```python
# Input:  {"address": {"city": "NY", "zip": "10001"}, "tags": ["vip"]}
# Output: {"address_city": "NY", "address_zip": "10001", "tags": '["vip"]'}
```

### normalize_bson_value(value) -> Any
Converts BSON extended JSON wrappers to Python native types:
- `{"$oid": "abc"}` → `"abc"`
- `{"$date": "2025-01-01"}` → `datetime (UTC)`
- `{"$numberDecimal": "9.99"}` → `9.99` (float)
- `{"$numberLong": "1234"}` → `1234` (int)
- `{"$timestamp": {"t": 1700000000, "i": 1}}` → `1700000000` (int, seconds)

### normalize_document(doc) -> dict
Applies `normalize_bson_value` recursively to every value in a document dict.

### explode_array_column(df, array_col, prefix="") -> pd.DataFrame
Explodes a column of JSON-encoded lists into one row per element.
If elements are dicts, normalizes their keys into columns (with optional prefix).

### enforce_schema(df, expected_columns, dtypes=None) -> pd.DataFrame
- Adds any missing expected columns as `pd.NA`
- Reorders columns: expected_columns first, then any extras
- Optionally coerces column types via `dtypes` dict

### coerce_column_to_consistent_type(series) -> pd.Series
Handles polymorphic types (same field is int in some docs, str in others).
Strategy: try numeric (if >80% succeed, return numeric), else return as str.

### apply_delete_markers(df, deletes_df, id_col="_id") -> pd.DataFrame
Sets `_deleted=True` and `_deleted_at=event_ts` for rows matching delete events.
Does NOT remove rows — soft delete only.

---

## transform.py — Additions Required

Add these functions. Do NOT modify the existing Gold functions.

### read_bronze_events(collection, date_filter=None) -> pd.DataFrame
Reads all Bronze Parquet files for a collection using glob.
```python
# No date_filter: data_lake/bronze/{collection}/**/*.parquet
# With date_filter="2025-01-05": data_lake/bronze/{collection}/date=2025-01-05/*.parquet
```
Returns empty DataFrame if no files found.

### resolve_latest_state(events_df, id_col="_id") -> pd.DataFrame
Core deduplication + event-merge logic:
1. Parse `full_document` JSON string from each row
2. For delete events, build a minimal doc from `document_key` with `_deleted=True`
3. Apply `normalize_document()` to each parsed doc
4. Apply `flatten_document()` to each parsed doc
5. Sort all events by `cluster_time` ascending
6. Group by document `_id`, keep only the last row (latest event wins)
7. Return DataFrame of flattened, normalized, latest-state documents

### clean_customers_from_events() -> pd.DataFrame
Reads Bronze events for "customers", calls `resolve_latest_state()`, then applies the same
cleaning rules as the existing `clean_customers()` but adapted for the MongoDB schema:
- `_id` → rename to `customer_id`
- `address_city` → rename to `city` (after flattening)
- Filter rows where `_deleted = True`
- Enforce schema: `["customer_id","first_name","last_name","email","city","created_at"]`

Do the same for `clean_products_from_events()`, `clean_orders_from_events()`,
`clean_order_items_from_events()`, `clean_payments_from_events()`.

### run_silver() — update to call *_from_events() variants
When Bronze is event-partitioned (new format), call the `*_from_events()` functions.
When Bronze is flat files (old format from extract.py), call the original `clean_*()` functions.
Detect which format is present: if `data_lake/bronze/customers/` is a directory, use events; if
`data_lake/bronze/customers.parquet` is a file, use the old format.

---

## load.py — Addition Required

### load_snowflake()
```python
def load_snowflake():
    import snowflake.connector
    conn = snowflake.connector.connect(
        account=SNOWFLAKE_ACCOUNT, user=SNOWFLAKE_USER, password=SNOWFLAKE_PASSWORD,
        warehouse=SNOWFLAKE_WAREHOUSE, database=SNOWFLAKE_DATABASE, schema=SNOWFLAKE_SCHEMA,
    )
    cursor = conn.cursor()
    for table_name, filename in GOLD_TABLES.items():
        parquet_path = os.path.join(GOLD_DIR, filename)
        cursor.execute(f"PUT file://{parquet_path} @~/{table_name}/ AUTO_COMPRESS=TRUE OVERWRITE=TRUE")
        cursor.execute(f"TRUNCATE TABLE IF EXISTS {table_name}")
        cursor.execute(f"""
            COPY INTO {table_name} FROM @~/{table_name}/
            FILE_FORMAT = (TYPE = 'PARQUET')
            MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
            PURGE = TRUE
        """)
    cursor.close()
    conn.close()
```

### Update run_load()
```python
def run_load():
    load_duckdb()
    load_postgres()
    if USE_SNOWFLAKE:
        load_snowflake()
```

---

## main.py — Additions Required

```python
# Add CLI flags
parser = argparse.ArgumentParser()
parser.add_argument("--streaming",       action="store_true")  # continuous consumer, no transform
parser.add_argument("--transform-only",  action="store_true")  # skip consume, re-run transform+load
parser.add_argument("--timeout",         type=int, default=60) # batch consumer timeout in seconds

# Batch mode (default): consume N seconds, then transform+load
def run_batch_pipeline(timeout):
    run_consumer(batch_mode=True, batch_timeout_seconds=timeout)
    run_transform()
    run_load()
```

---

## Race Condition Rules — Always Apply These

When writing consumer.py and transform.py, these rules are non-negotiable:

1. **Partition by `_id`** — add `"document.id.strategy": "BsonOidProducerIdStrategy"` to connector config so all events for one document go to one partition.

2. **Commit after Bronze write** — never call `consumer.commit()` before `flush_to_bronze()` returns.

3. **Sort by clusterTime before deduplication** — in `resolve_latest_state()`, always sort ascending by `cluster_time` before groupby. Never group without sorting first.

4. **Soft delete only** — never remove a row from Silver. Set `_deleted=True`, `_deleted_at=ts`.

5. **cooperative-sticky rebalancing** — always set in KafkaConsumer constructor.

6. **Full Bronze replay** — Silver is always rebuilt from all Bronze events. Never do incremental Silver updates. Bronze is append-only and immutable.

---

## Kafka Event Handling Rules

| operationType | full_document | Action |
|---|---|---|
| `insert` | Present | Parse, flatten, normalize → Silver |
| `update` | Present (via updateLookup) | Same as insert |
| `replace` | Present | Same as insert |
| `delete` | Absent (None) | Write `{_id, _deleted:True, _deleted_at}` to Bronze |
| `invalidate` | Absent | Log warning; connector auto-restarts stream |
| `drop`, `rename` | Absent | Log warning; no Bronze write |

For `delete` events: extract `_id` from `documentKey`, not from `fullDocument` (which is None).

---

## BSON Type Rules — Always Convert These

Never leave BSON wrapper dicts in a DataFrame. Always convert before creating rows:

| Pattern in JSON | Required action |
|---|---|
| `{"$oid": "..."}` | `str(v["$oid"])` |
| `{"$date": "..."}` | `pd.to_datetime(v["$date"], utc=True)` |
| `{"$numberDecimal": "..."}` | `float(v["$numberDecimal"])` |
| `{"$numberLong": "..."}` | `int(v["$numberLong"])` |
| `{"$timestamp": {"t": N, "i": M}}` | `v["$timestamp"]["t"]` (use seconds, ignore increment for storage) |

---

## Schema Drift Rules

When a MongoDB document has unexpected fields:
- **Missing expected field** → `pd.NA` via `enforce_schema()`. Never raise KeyError.
- **New unexpected field** → keep as extra column in Silver (do not drop silently).
- **Type mismatch** → `coerce_column_to_consistent_type()`. Log the column name and mismatch.
- **Validation** → enforce types at MongoDB level using `$jsonSchema`. That is the root fix.

---

## Bronze Layer — Layout Rules

```
data_lake/bronze/
  {collection}/
    date={YYYY-MM-DD}/
      events_{unix_timestamp_int}.parquet
```

- One file per flush (100 events or 10 seconds, whichever comes first)
- Multiple files per day partition are normal and expected
- Files are never deleted or overwritten (append-only)
- `transform.py` reads all files via glob and deduplicates in memory

---

## Silver Layer — Output Schema (Unchanged)

These column sets must match the existing Gold aggregation functions exactly:

| Collection | Required columns |
|---|---|
| customers_clean | customer_id, first_name, last_name, email, city, created_at |
| products_clean | product_id, product_name, category, price |
| orders_clean | order_id, customer_id, order_date, total_amount |
| order_items_clean | order_item_id, order_id, product_id, quantity, unit_price, line_total |
| payments_clean | payment_id, order_id, payment_method, payment_amount, payment_date |

Add `_deleted` (bool) and `_deleted_at` (datetime or NaT) to all Silver tables.
Gold functions filter `WHERE _deleted != True` before aggregating.

---

## Testing Requirements

### Unit tests (no Docker) — must pass before any integration work
- `test_schema_handler.py`:
  - `test_flatten_simple_nested()` — verify `address.city → address_city`
  - `test_flatten_array_as_json()` — verify arrays become JSON strings, not rows
  - `test_normalize_objectid()` — `{"$oid": "abc"}` → `"abc"`
  - `test_normalize_date()` — `{"$date": "2025-01-01"}` → datetime
  - `test_enforce_schema_adds_missing()` — missing column added as NaN
  - `test_enforce_schema_reorders()` — expected columns appear first
  - `test_apply_delete_markers()` — `_deleted=True` set on matching row

- `test_consumer.py`:
  - `test_parse_insert_event()` — verify all envelope fields populated
  - `test_parse_update_event()` — verify `updated_fields` populated
  - `test_parse_delete_event()` — verify `full_document=None`, `operation_type="delete"`
  - `test_parse_invalid_json()` — verify `None` returned, no exception raised

### Integration test (Docker required)
`test_integration.py — test_insert_flows_to_gold()`:
1. Insert 1 customer into MongoDB
2. Sleep 3s
3. `run_consumer(batch_mode=True, batch_timeout_seconds=10)`
4. `run_transform()`
5. `run_load()`
6. Query DuckDB: `SELECT * FROM customer_metrics WHERE customer_id = {inserted_id}`
7. Assert row exists
8. Cleanup: delete from MongoDB

---

## Implementation Order

Do not skip steps. Each step has a verification gate.

1. `docker-compose.yml` → `docker compose up -d` → `docker ps` (4 containers running)
2. Init replica set → verify `rs0 [direct: primary]`
3. Kafka smoke test → produce + consume a test message
4. `connector_config.json` → register → verify `RUNNING`
5. `seed_mongo.py` → run → `db.customers.countDocuments()` == 20
6. Watch topic live → insert 1 MongoDB doc → event appears in console consumer
7. `config.py` — add new constants
8. `checkpoints.py` + `test_checkpoints.py` → `pytest` passes
9. `schema_handler.py` + `test_schema_handler.py` → `pytest` passes
10. `consumer.py` + `test_consumer.py` → `pytest` passes
11. `python consumer.py --batch --timeout 30` → Bronze Parquet files created
12. Enhance `transform.py` → `python main.py --transform-only` → Silver + Gold rebuilt
13. Enhance `load.py` (Snowflake path) → `run_load()` succeeds
14. `python main.py --timeout 60` → full pipeline completes → Metabase unchanged
15. `pytest tests/test_integration.py -v` → passes
16. Update `run_pipeline.bat` → Task Scheduler test run → `pipeline.log` shows success

---

## What Not to Do

- Do not modify `build_customer_metrics()`, `build_product_metrics()`, `build_monthly_sales()`.
- Do not change the Silver output column names — Gold functions depend on them.
- Do not use `enable_auto_commit=True` in KafkaConsumer.
- Do not delete Bronze files — they are the immutable raw event store.
- Do not hard-delete rows from Silver — always soft delete (`_deleted=True`).
- Do not commit Kafka offset before `flush_to_bronze()` completes.
- Do not use eager partition assignment — always use cooperative-sticky.
- Do not leave BSON wrapper dicts (`{"$oid": ...}`) in DataFrames.
- Do not assume `full_document` is present for delete events — it is always None.
- Do not add Snowflake connector calls unless `USE_SNOWFLAKE=true` — it requires credentials.
