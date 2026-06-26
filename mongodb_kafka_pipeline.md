# MongoDB + Kafka ELT Pipeline: Architecture & Design Guide

> Extension of the existing PostgreSQL → Bronze/Silver/Gold → DuckDB → Metabase pipeline.
> This document covers: architecture, race conditions, NoSQL→SQL transformations,
> Kafka event handling, and Snowflake integration.

---

## Table of Contents

1. [Architecture Overview](#1-architecture-overview)
2. [Why MongoDB Needs Kafka](#2-why-mongodb-needs-kafka)
3. [Local Setup (Docker)](#3-local-setup-docker)
4. [MongoDB → Kafka (CDC)](#4-mongodb--kafka-cdc)
5. [Race Condition Handling](#5-race-condition-handling)
6. [Kafka Event Types & Handling](#6-kafka-event-types--handling)
7. [NoSQL → SQL Transformation Challenges](#7-nosql--sql-transformation-challenges)
8. [Loading into Metabase & Snowflake](#8-loading-into-metabase--snowflake)
9. [New File Structure](#9-new-file-structure)
10. [Implementation Sequence](#10-implementation-sequence)
11. [Key Concepts Glossary](#11-key-concepts-glossary)

---

## 1. Architecture Overview

### Current Architecture (Batch, PostgreSQL)

```
PostgreSQL sales_db
    │  (daily full table pull via SQLAlchemy)
    ▼
extract.py
    │
    ▼
Bronze Layer  →  Silver Layer  →  Gold Layer
(raw Parquet)    (cleaned)        (aggregated)
    │
    ▼
load.py  →  analytics.duckdb  +  PostgreSQL gold tables
    │
    ▼
Metabase (Docker, port 3000)
```

### New Architecture (Event-Driven, MongoDB + Kafka)

```
MongoDB sales_db  ← must run as a replica set
    │
    │  Change Streams  (every insert / update / replace / delete)
    ▼
MongoDB Kafka Connector  (runs inside Kafka Connect container)
    │
    │  Kafka Topics (one per collection):
    │    mongo.sales_db.customers
    │    mongo.sales_db.products
    │    mongo.sales_db.orders
    │    mongo.sales_db.order_items
    │    mongo.sales_db.payments
    ▼
Kafka Broker  (Docker)
    │
    ▼
consumer.py  ← NEW  (replaces extract.py for streaming mode)
    │  • reads raw Kafka events
    │  • handles all operationTypes (insert/update/delete/replace/invalidate)
    │  • writes raw events to Bronze, partitioned by date
    ▼
data_lake/bronze/
  customers/date=2025-01-05/events_1234567890.parquet
  orders/date=2025-01-05/events_1234567890.parquet
  ...
    │
    ▼
transform.py  ← ENHANCED
    │  • reads event Parquets from Bronze
    │  • resolves latest document state per _id
    │  • flattens nested documents
    │  • explodes array fields
    │  • handles schema drift
    │  • marks deleted documents
    ▼
Silver Layer  →  Gold Layer  (same structure as before)
    │
    ▼
load.py  ← ENHANCED
    ├── analytics.duckdb         →  Metabase (existing path)
    ├── PostgreSQL gold tables   →  Metabase (existing path)
    └── Snowflake (optional)     →  Metabase Cloud / Snowsight
```

---

## 2. Why MongoDB Needs Kafka

### PostgreSQL was simple: pull model
The old pipeline ran a SQL query (`SELECT * FROM customers`) once a day. It always got the full
current state of the table. No events, no history.

### MongoDB with Kafka: push model (event-driven)
When you add Kafka to the stack, MongoDB **pushes** every change (insert, update, delete) as an
event to Kafka in real time. Your pipeline then **consumes** those events and builds the data lake
incrementally instead of re-reading everything from scratch each day.

**Benefits:**
- Near-real-time data (minutes instead of hours)
- Captures deletes and updates (not just the final snapshot)
- Decoupled: Kafka buffers events so your pipeline can be slow without losing data
- Scales: add more consumers without touching MongoDB

**The catch:**
- More complexity — you must handle event ordering, duplicates, and all event types
- MongoDB's document model (nested JSON) doesn't map directly to SQL tables
- Schema is flexible — different documents can have different fields

---

## 3. Local Setup (Docker)

### Prerequisites
- Docker Desktop for Windows (with WSL 2 backend)
- New Python packages to add to requirements.txt: `pymongo>=4.6.0`, `kafka-python>=2.0.2`, `pytest`

### docker-compose.yml

```yaml
version: "3.8"

services:

  mongo:
    image: mongo:7.0
    container_name: mongo
    ports:
      - "27017:27017"
    command: ["--replSet", "rs0", "--bind_ip_all"]
    volumes:
      - mongo_data:/data/db

  zookeeper:
    image: confluentinc/cp-zookeeper:7.6.0
    container_name: zookeeper
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000

  kafka:
    image: confluentinc/cp-kafka:7.6.0
    container_name: kafka
    depends_on: [zookeeper]
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
      KAFKA_AUTO_CREATE_TOPICS_ENABLE: "true"

  kafka-connect:
    image: confluentinc/cp-kafka-connect:7.6.0
    container_name: kafka-connect
    depends_on: [kafka, mongo]
    ports:
      - "8083:8083"
    environment:
      CONNECT_BOOTSTRAP_SERVERS: kafka:9092
      CONNECT_REST_PORT: 8083
      CONNECT_GROUP_ID: connect-group
      CONNECT_CONFIG_STORAGE_TOPIC: connect-configs
      CONNECT_OFFSET_STORAGE_TOPIC: connect-offsets
      CONNECT_STATUS_STORAGE_TOPIC: connect-status
      CONNECT_CONFIG_STORAGE_REPLICATION_FACTOR: 1
      CONNECT_OFFSET_STORAGE_REPLICATION_FACTOR: 1
      CONNECT_STATUS_STORAGE_REPLICATION_FACTOR: 1
      CONNECT_KEY_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      CONNECT_VALUE_CONVERTER: org.apache.kafka.connect.json.JsonConverter
      CONNECT_PLUGIN_PATH: /usr/share/confluent-hub-components
    command:
      - bash
      - -c
      - |
        confluent-hub install --no-prompt mongodb/kafka-connector:1.13.0
        /etc/confluent/docker/run

volumes:
  mongo_data:
```

### Start everything
```bash
docker compose up -d
```

### Initialize MongoDB replica set (one-time only)
```bash
docker exec -it mongo mongosh --eval \
  "rs.initiate({_id:'rs0', members:[{_id:0, host:'localhost:27017'}]})"
```

Verify: the shell prompt changes to `rs0 [direct: primary]`.

**Why replica set?**
MongoDB Change Streams only work on replica sets. A single standalone MongoDB instance cannot
emit change events. The `--replSet rs0` flag creates a single-node replica set that behaves
identically to a multi-node one for development purposes, at zero extra cost.

---

## 4. MongoDB → Kafka (CDC)

### What is CDC?
Change Data Capture (CDC) means automatically capturing every insert, update, and delete from the
database and forwarding those changes downstream. MongoDB does this via **Change Streams** — a native
feature that lets applications subscribe to a real-time stream of changes on a collection.

### Debezium vs MongoDB Kafka Connector
For a single MongoDB source, use the **MongoDB official Kafka Connector** (`mongodb/kafka-connector`).
It installs with one command inside the Kafka Connect container (shown above).

Use **Debezium** only when you need CDC from multiple different databases simultaneously
(e.g., MySQL + PostgreSQL + MongoDB in the same pipeline).

### connector_config.json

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

**Critical setting — `"change.stream.full.document": "updateLookup"`**

By default, MongoDB update events only contain the *delta* (just the changed fields):
```json
{
  "operationType": "update",
  "updateDescription": {
    "updatedFields": {"email": "new@email.com"},
    "removedFields": []
  }
  // fullDocument is NOT here — you only see what changed
}
```

With `updateLookup`, MongoDB fetches the complete post-update document and includes it:
```json
{
  "operationType": "update",
  "fullDocument": {
    "_id": {"$oid": "64b1234abc..."},
    "first_name": "Alice",
    "email": "new@email.com",
    "city": "New York"
    // ALL fields, not just changed ones
  }
}
```

This makes transformation much simpler: every event type (insert, update, replace) has a full
document, and you can treat them all the same way.

### Register the connector (PowerShell)
```powershell
Invoke-RestMethod -Method POST -Uri "http://localhost:8083/connectors" `
  -ContentType "application/json" -InFile "connector_config.json"
```

### Verify connector is running
```powershell
Invoke-RestMethod -Uri "http://localhost:8083/connectors/mongo-sales-source/status"
```

### What a raw Kafka event looks like (insert)
```json
{
  "operationType": "insert",
  "clusterTime": {"$timestamp": {"t": 1700000000, "i": 1}},
  "ns": {"db": "sales_db", "coll": "customers"},
  "documentKey": {"_id": {"$oid": "64b1234abc..."}},
  "fullDocument": {
    "_id": {"$oid": "64b1234abc..."},
    "first_name": "Alice",
    "last_name": "Johnson",
    "email": "alice@email.com",
    "address": {"city": "New York", "zip": "10001"},
    "created_at": {"$date": "2025-01-01T00:00:00Z"},
    "tags": ["vip", "newsletter"]
  }
}
```

Notice MongoDB-specific types: `$oid`, `$date`, `$timestamp`. These must be converted to Python
native types before loading into pandas DataFrames.

---

## 5. Race Condition Handling

### What is a race condition in Kafka?
A race condition is when two or more events arrive in the wrong order, or the same event is
processed twice, causing incorrect data in your pipeline output.

### Race Condition 1: Out-of-Order Events

**The problem:**
Kafka uses *partitions* to distribute messages across brokers. Kafka only guarantees ordering
*within* a single partition — not across partitions. If a customer's INSERT lands on partition 0
and their UPDATE lands on partition 1, the UPDATE might be processed before the INSERT, resulting
in a customer row with updated data but no original data.

**The solution — partition by document key:**
Configure the MongoDB connector to use the document's `_id` as the Kafka message key.
Kafka uses consistent hashing: all messages with the same key always go to the same partition.
So all events for customer `64b1234` always go to partition 0, in order.

```json
"document.id.strategy": "com.mongodb.kafka.connect.source.producer.id.BsonOidProducerIdStrategy"
```

**Safety net in transform.py:**
Even if ordering is somehow disrupted, `resolve_latest_state()` sorts all events by MongoDB's
`clusterTime` (a monotonically increasing logical clock) before picking the latest state per `_id`.

---

### Race Condition 2: Duplicate Events (At-Least-Once Delivery)

**The problem:**
Kafka guarantees at-least-once delivery. If your consumer crashes *after* writing the event to
Bronze but *before* committing the offset back to Kafka, Kafka re-delivers the event on restart.
The same event is processed twice.

**The solution — manual offset commit + idempotent transform:**

Step 1: In `consumer.py`, never use `enable_auto_commit=True`. Instead:
```python
consumer = KafkaConsumer(..., enable_auto_commit=False)

flush_to_bronze(event_buffer)   # write to Bronze FIRST
consumer.commit()               # THEN commit offset
```
If the crash happens between these two lines, Bronze may have a duplicate event file.
That's okay — Bronze is append-only, duplicates are expected and handled in the next step.

Step 2: In `transform.py`, `resolve_latest_state()` deduplicates:
```python
# Sort by clusterTime (handles out-of-order)
events_df = events_df.sort_values("cluster_time", ascending=True)
# Keep only latest event per _id (group by _id, take last row)
latest = events_df.groupby("_doc_id").last().reset_index(drop=True)
```
Running the same event twice produces the same result — this is called *idempotent processing*.

---

### Race Condition 3: Concurrent Writes to the Same Document

**The problem:**
Two application servers update the same customer document at the exact same millisecond.
Which update gets captured? Can they interleave?

**The solution — MongoDB handles this:**
MongoDB takes a lock on each document for every write. Only one write can modify a document
at a time. The second writer waits until the first is done. MongoDB's change stream then emits
both updates in order, with different `clusterTime` increment values (`i` field). Our
`resolve_latest_state()` picks the one with the higher `clusterTime`, which is the true last write.

---

### Race Condition 4: Late-Arriving Data

**The problem:**
Due to network lag, an event with `clusterTime = T-60 seconds` arrives 60 seconds after you've
already processed events with `clusterTime = T`. Your Silver table already reflects the newer state.

**The solution — full Bronze replay:**
The Bronze layer is append-only and never deleted. Every pipeline run reads **all** Bronze events
for all collections, sorts by `clusterTime`, and rebuilds Silver from scratch. A late-arriving event
is automatically included in the next pipeline run without any special handling.

For a production streaming setup, you would use *watermarking*: hold the Silver write for a
"grace period" (e.g., 2 minutes) to allow late events to arrive before finalizing the window.

---

### Race Condition 5: Consumer Group Rebalancing

**The problem:**
When a new consumer joins the consumer group (or an existing one crashes), Kafka redistributes
partitions. With the default "eager" protocol, ALL consumers stop processing, then restart with
new partition assignments. Events during this window are delayed.

**The solution — cooperative sticky rebalancing:**
```python
consumer = KafkaConsumer(
    ...,
    partition_assignment_strategy=["cooperative-sticky"]
)
```
The cooperative sticky protocol only revokes partitions that need to move. All other partitions
keep running uninterrupted. Rebalancing time drops from seconds to milliseconds.

---

### Race Condition Summary Table

| Scenario | Root Cause | Solution |
|---|---|---|
| Out-of-order events | Events spread across partitions | Partition by `_id` key; sort by `clusterTime` in transform |
| Duplicate events | At-least-once delivery + crash | Commit offset after Bronze write; deduplicate by `_id + clusterTime` |
| Concurrent writes | Two writers, same document | MongoDB document-level locks; pick latest by `clusterTime` |
| Late data | Network lag | Full Bronze replay each run |
| Consumer rebalance | Partition reassignment | `cooperative-sticky` assignment strategy |

---

## 6. Kafka Event Types & Handling

MongoDB can emit 7 event types. Your consumer must handle all of them.

### `insert`
Full document is included. Straightforward.
```python
if op_type == "insert":
    doc = json.loads(event["full_document"])
    # flatten, normalize types, write to Silver
```

### `update`
With `updateLookup` configured (Section 4), the full post-update document is included.
Treat exactly like insert — latest state overwrites the Silver row.
```python
if op_type == "update":
    doc = json.loads(event["full_document"])   # complete post-update document
    # same path as insert
```

Without `updateLookup`:
```python
# HARDER path (avoid this)
updated_fields = event["updated_fields"]       # {"email": "new@email.com"}
# Must merge delta with previous Silver state — complex and error-prone
```

### `replace`
The entire document was replaced (equivalent to HTTP PUT). Full document included.
Treat identically to insert.

### `delete`
**No full_document** — the document is gone. Only the `_id` is available via `documentKey`.

```python
if op_type == "delete":
    doc_key = json.loads(event["document_key"])
    doc_id = doc_key.get("_id", {}).get("$oid", "")
    # Write a delete marker to Bronze:
    # {"_id": "64b1234abc...", "_deleted": True, "_deleted_at": "2025-01-05T10:30:00Z"}
```

In Silver, mark the row rather than removing it:
```python
df.loc[df["_id"] == doc_id, "_deleted"] = True
df.loc[df["_id"] == doc_id, "_deleted_at"] = event_ts
```

**Why soft delete?**
If you hard-delete a customer from Silver, their historical orders still exist in the orders Silver
table. Your Gold `customer_metrics` JOIN would break. Soft deletes preserve referential integrity
and allow historical reporting. Gold queries filter `WHERE _deleted = False` for active customers.

### `invalidate`
The change stream was invalidated (collection dropped, database dropped, or stream timed out).
The MongoDB Kafka Connector handles this automatically — it restarts the change stream.

### `drop` / `rename` / `dropDatabase`
Rare administrative operations. Log them and alert. The connector restarts the stream.

---

### Normalized Event Envelope
Every Kafka message, regardless of operationType, is normalized to this flat dict before writing to Bronze:

```python
{
    "event_id":        "8264b1a2...",     # MongoDB resume token (unique event ID)
    "operation_type":  "insert",          # insert / update / replace / delete / invalidate
    "cluster_time":    1700000000,        # MongoDB logical clock (seconds, for sorting)
    "event_ts":        "2025-01-05T...",  # human-readable timestamp (UTC)
    "document_key":    '{"_id":{"$oid":"64b..."}}',  # always present (used for deletes)
    "full_document":   '{"_id":...}',     # JSON string of full document (None for deletes)
    "updated_fields":  '{"email":"..."}', # only populated for update events
    "removed_fields":  '[]',              # only populated for update events
    "collection":      "customers",       # which collection this event came from
}
```

---

## 7. NoSQL → SQL Transformation Challenges

MongoDB is a *document database*: data is stored as nested JSON (BSON) with flexible schemas.
SQL is *relational*: flat tables, fixed schemas, typed columns.

Moving from one to the other requires solving these 7 challenges. All helpers live in `schema_handler.py`.

---

### Challenge 1: Nested Documents → Flat Columns

**MongoDB document:**
```json
{
  "name": "Alice",
  "address": {
    "city": "New York",
    "zip": "10001",
    "country": "US"
  }
}
```

**Problem:** Pandas/SQL cannot have a dict as a column value.

**Solution — recursive flattening:**
```python
def flatten_document(doc, sep="_"):
    # address.city  →  address_city
    # address.zip   →  address_zip
    # name          →  name  (unchanged)
```

Result:
```
name="Alice", address_city="New York", address_zip="10001", address_country="US"
```

---

### Challenge 2: Array Fields → Multiple Rows

**MongoDB document (order with embedded items):**
```json
{
  "order_id": "o1",
  "items": [
    {"product_id": "p1", "qty": 2},
    {"product_id": "p2", "qty": 1}
  ]
}
```

**Problem:** SQL tables have one value per cell — arrays don't fit.

**Solution — explode:**
```python
df = df.explode("items")                      # one row per array element
df = pd.json_normalize(df["items"].tolist())  # expand dict keys into columns
```

Result:
```
order_id=o1, product_id=p1, qty=2
order_id=o1, product_id=p2, qty=1
```

This is equivalent to SQL's `UNNEST` or `LATERAL JOIN`.

**Note for this project:** If MongoDB stores `order_items` as a separate collection (as this
project's schema mirrors the PostgreSQL design), no exploding is needed — each order_item is
its own document/event.

---

### Challenge 3: ObjectId → String

MongoDB uses a 12-byte BSON ObjectId as the default primary key, encoded in JSON as:
```json
{"_id": {"$oid": "64b1234abc..."}}
```

**Problem:** This is a dict — pandas/SQL don't know what to do with it.

**Solution:**
```python
def normalize_bson_value(value):
    if isinstance(value, dict) and "$oid" in value:
        return str(value["$oid"])    # "64b1234abc..."
```

After conversion, rename `_id` to `customer_id` (or the appropriate column name) to match
what the existing Gold aggregation functions expect.

---

### Challenge 4: All BSON Type Conversions

| BSON Type in JSON | Example | Python Conversion |
|---|---|---|
| ObjectId | `{"$oid": "64b..."}` | `str(value["$oid"])` |
| Date | `{"$date": "2025-01-01"}` | `pd.to_datetime(value["$date"], utc=True)` |
| Decimal128 | `{"$numberDecimal": "9.99"}` | `float(value["$numberDecimal"])` |
| Int64 | `{"$numberLong": "1234"}` | `int(value["$numberLong"])` |
| Timestamp | `{"$timestamp": {"t": 1700000000, "i": 1}}` | `value["$timestamp"]["t"]` (seconds) |
| Array | `["vip", "newsletter"]` | `json.dumps(list)` then explode or keep as JSON string |
| Embedded doc | `{"city": "NY"}` | Recursive flatten |

---

### Challenge 5: Schema Drift (Flexible Schema)

**The problem:** MongoDB allows different documents to have different fields.
```json
{"order_id": "o1", "discount": 10}           // has discount
{"order_id": "o2"}                            // no discount
{"order_id": "o3", "promo_code": "SAVE10"}   // completely new field
```

When you load these into a DataFrame and then a SQL table:
- `discount` needs a column — but what about rows that don't have it?
- `promo_code` is a brand-new field — do you add a new SQL column? Alert? Drop it?

**Solution — `enforce_schema(df, expected_columns)`:**
```python
for col in expected_columns:
    if col not in df.columns:
        df[col] = pd.NA    # add missing column as NULL
```

- Missing fields become `NaN` (SQL NULL) — safe to handle downstream
- New unexpected fields are kept as extra columns (for debugging) or dropped
- Your SQL schema stays stable while MongoDB documents evolve

---

### Challenge 6: Missing Field vs NULL

In MongoDB there are two different states:
```json
{"order_id": "o1", "discount": null}    // discount exists but is null
{"order_id": "o2"}                      // discount field doesn't exist at all
```

Both become `None` in Python after `json.loads()`. The difference is lost, but that's usually fine
for analytics. `flatten_document()` iterates `.items()` so absent keys are simply not emitted —
`enforce_schema()` then backfills them as `pd.NA`. Both absent and null become identical `NaN`.

---

### Challenge 7: Polymorphic Types

The same field has different Python types across documents:
```json
{"price": 10}        // int
{"price": 10.99}     // float
{"price": "free"}    // string!
```

**Problem:** A pandas column can only have one dtype. Mixed types cause silent data loss.

**Solution — coerce with fallback:**
```python
numeric = pd.to_numeric(series, errors="coerce")   # "free" → NaN
if numeric.notna().sum() > len(series) * 0.8:       # >80% convertible?
    return numeric                                   # use numeric column
else:
    return series.astype(str)                        # fall back to string
```

**Root fix:** Use MongoDB's `$jsonSchema` validators to enforce types at the database layer
before data ever reaches Kafka. Prevention beats correction.

---

## 8. Loading into Metabase & Snowflake

### Current Metabase setup (unchanged)
Gold Parquet → `load_postgres()` → PostgreSQL gold tables → Metabase (via PostgreSQL driver)

This continues to work exactly as before. The only change is that Gold data now comes from
MongoDB events (via Bronze/Silver processing) instead of a direct PostgreSQL pull.

---

### Adding Snowflake as an optional second destination

**When to use Snowflake instead of DuckDB:**

| | DuckDB | Snowflake |
|---|---|---|
| Cost | Free forever | Free trial; then per compute-credit |
| Setup | Zero — already working | Account + credentials + Python connector |
| Query speed (< 1 GB data) | Faster (in-process, no network) | Slower (network round-trip) |
| Query speed (> 10 GB data) | Limited by laptop RAM | Scales to petabytes |
| Concurrent dashboard users | 1 (file lock) | Hundreds |
| Metabase connection | Free Community edition | Needs Snowflake JDBC driver |
| Portfolio value | Data lake architecture | Cloud DW experience |

**Recommendation:** Keep DuckDB as the primary destination (already working, free, fast for small
data). Add Snowflake as an optional path using an environment variable so you can demonstrate both:

```python
# load.py
def run_load():
    load_duckdb()
    load_postgres()
    if os.getenv("USE_SNOWFLAKE", "false").lower() == "true":
        load_snowflake()
```

**Snowflake load approach:**
```python
import snowflake.connector

conn = snowflake.connector.connect(account=..., user=..., password=..., ...)
cursor = conn.cursor()

# Upload Parquet to internal stage
cursor.execute("PUT file://data_lake/gold/customer_metrics.parquet @~/customer_metrics/ OVERWRITE=TRUE")

# Copy from stage into table
cursor.execute("""
    COPY INTO customer_metrics
    FROM @~/customer_metrics/
    FILE_FORMAT = (TYPE = 'PARQUET')
    MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
    PURGE = TRUE
""")
```

---

## 9. New File Structure

```
DATA_ENG/
│
├── config.py               ENHANCED — add MONGO_URI, KAFKA_BROKERS, KAFKA_TOPICS,
│                                      CHECKPOINT_DIR, Snowflake credentials
│
├── consumer.py             NEW — Kafka consumer
│                                 • parse_kafka_message(raw_bytes) -> dict
│                                 • flush_to_bronze(event_buffer) -> None
│                                 • run_consumer(batch_mode, timeout) -> None
│
├── schema_handler.py       NEW — all NoSQL→SQL transformation helpers
│                                 • flatten_document(doc) -> dict
│                                 • normalize_bson_value(value) -> Any
│                                 • normalize_document(doc) -> dict
│                                 • explode_array_column(df, col) -> DataFrame
│                                 • enforce_schema(df, expected_cols) -> DataFrame
│                                 • apply_delete_markers(df, deletes_df) -> DataFrame
│
├── checkpoints.py          NEW — persist Kafka offsets + MongoDB resume tokens to disk
│                                 • save_kafka_offsets(offsets) -> None
│                                 • load_kafka_offsets() -> dict
│                                 • save_resume_token(collection, token) -> None
│                                 • get_resume_token(collection) -> dict | None
│
├── transform.py            ENHANCED — add event-based Bronze reading
│                                 + read_bronze_events(collection, date_filter) -> DataFrame
│                                 + resolve_latest_state(events_df) -> DataFrame
│                                 + clean_customers_from_events() -> DataFrame
│                                 (Gold functions unchanged)
│
├── load.py                 ENHANCED — add Snowflake loader
│                                 + load_snowflake() -> None
│                                 (existing DuckDB + PostgreSQL loaders unchanged)
│
├── main.py                 ENHANCED — add run modes
│                                 python main.py                    # batch (default)
│                                 python main.py --streaming        # continuous consumer
│                                 python main.py --transform-only   # skip consume
│                                 python main.py --timeout 120      # 120s batch window
│
├── seed_mongo.py           NEW — populate MongoDB collections with same data as
│                                 sql/02_sample_data.sql (but as JSON docs with nested fields)
│
├── docker-compose.yml      NEW — MongoDB + ZooKeeper + Kafka + Kafka Connect
│
├── connector_config.json   NEW — MongoDB Kafka Source Connector registration config
│
├── requirements.txt        ENHANCED — add pymongo>=4.6.0, kafka-python>=2.0.2, pytest
│
├── run_pipeline.bat        UPDATED — add MONGO_URI, KAFKA_BROKERS env vars
│
├── checkpoints/            AUTO-CREATED at runtime
│   ├── kafka_offsets.json
│   └── mongo_resume_tokens.json
│
├── data_lake/
│   ├── bronze/             RESTRUCTURED — partitioned by collection + date
│   │   ├── customers/date=2025-01-05/events_1234567890.parquet
│   │   ├── orders/date=2025-01-05/events_1234567890.parquet
│   │   └── ...
│   ├── silver/             UNCHANGED format (same _clean.parquet files)
│   └── gold/               UNCHANGED format (same 3 aggregation files)
│
└── tests/
    ├── test_schema_handler.py    (no Docker needed — pure Python unit tests)
    ├── test_consumer.py          (no Docker needed — test parse_kafka_message())
    └── test_integration.py       (Docker required — full pipeline round-trip)
```

---

## 10. Implementation Sequence

Work through these steps in order. Each step has a clear verification before moving on.

### Phase 1: Infrastructure

**Step 1** — Create `docker-compose.yml`. Run `docker compose up -d`.
```bash
docker ps   # all 4 containers should be running
```

**Step 2** — Initialize MongoDB replica set (one-time):
```bash
docker exec -it mongo mongosh --eval "rs.initiate({_id:'rs0',members:[{_id:0,host:'localhost:27017'}]})"
```
Verify: prompt shows `rs0 [direct: primary]`

**Step 3** — Verify Kafka works:
```bash
docker exec kafka kafka-console-producer --bootstrap-server localhost:9092 --topic test-topic
# type "hello world" then Ctrl+C

docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic test-topic --from-beginning
# should print "hello world"
```

**Step 4** — Register the MongoDB Kafka Connector:
```powershell
Invoke-RestMethod -Method POST -Uri "http://localhost:8083/connectors" -ContentType "application/json" -InFile "connector_config.json"
```
Verify: `http://localhost:8083/connectors/mongo-sales-source/status` shows `"state": "RUNNING"`

---

### Phase 2: Data Seeding

**Step 5** — Create `seed_mongo.py` (mirrors `sql/02_sample_data.sql` but with realistic nested
MongoDB structure: `address: {city: ..., zip: ...}`, `tags: [...]`). Run it:
```bash
python seed_mongo.py
docker exec -it mongo mongosh sales_db --eval "db.customers.countDocuments()"
# should print 20
```

**Step 6** — Watch a Kafka topic to confirm events flow:
```bash
docker exec kafka kafka-console-consumer --bootstrap-server localhost:9092 --topic mongo.sales_db.customers --from-beginning
```
Insert one customer in MongoDB, then watch the event appear in the consumer output within 1–2 seconds.

---

### Phase 3: Python Code

**Step 7** — Update `config.py` with MongoDB, Kafka, and Snowflake settings.

**Step 8** — Create `checkpoints.py`. Write unit tests and run:
```bash
pytest tests/test_checkpoints.py -v
```

**Step 9** — Create `schema_handler.py`. Write unit tests (no Docker needed) and run:
```bash
pytest tests/test_schema_handler.py -v
```
Test cases needed: `flatten_document`, `normalize_bson_value` for each BSON type,
`enforce_schema` adds missing columns, `explode_array_column`, `apply_delete_markers`.

**Step 10** — Create `consumer.py`. Run in batch mode and verify Bronze files:
```bash
python consumer.py --batch --timeout 30
# check: data_lake/bronze/customers/date=.../events_*.parquet exists
```

**Step 11** — Enhance `transform.py`. Run transform-only to verify Silver and Gold rebuilt:
```bash
python main.py --transform-only
```

**Step 12** — Add `load_snowflake()` to `load.py` (behind `USE_SNOWFLAKE=false` by default).

**Step 13** — Full pipeline run:
```bash
python main.py --timeout 60
```
Verify Metabase dashboards still show correct data.

---

### Phase 4: Testing & Automation

**Step 14** — Run integration test (Docker required):
```bash
pytest tests/test_integration.py -v
```
Covers: insert customer → pipeline run → customer in DuckDB Gold table.
Also tests: delete customer → pipeline run → `_deleted=True` in Silver.

**Step 15** — Update `run_pipeline.bat`:
```bat
SET MONGO_URI=mongodb://localhost:27017/?replicaSet=rs0
SET KAFKA_BROKERS=localhost:9092
SET USE_SNOWFLAKE=false
```
Test the Task Scheduler entry runs successfully. Check `pipeline.log` for errors.

---

## 11. Key Concepts Glossary

| Term | Definition |
|---|---|
| **Change Stream** | MongoDB's native mechanism to watch a collection for inserts, updates, and deletes in real time |
| **CDC** | Change Data Capture — capturing every database change and forwarding it downstream |
| **Replica Set** | A MongoDB cluster (or single-node) that enables Change Streams and high availability |
| **Resume Token** | MongoDB's equivalent of a Kafka offset — a pointer in the change stream so the consumer can resume after a crash |
| **Kafka Partition** | A shard of a Kafka topic. Each partition is an ordered log. Ordering is guaranteed within one partition only |
| **Consumer Group** | A set of consumers sharing the work of reading a Kafka topic. Each partition is assigned to exactly one consumer in the group |
| **Offset** | Kafka's position pointer — the number of messages consumed from a partition. Committing an offset tells Kafka "I've processed up to here" |
| **At-Least-Once** | Kafka's default delivery guarantee: every message is delivered at least once, but duplicates are possible |
| **Idempotent** | An operation that produces the same result when applied multiple times. Idempotent consumers handle duplicates safely |
| **Watermark** | A threshold in time-based stream processing: "do not process any event older than T-5 minutes" — bounds how late data can arrive |
| **Schema Drift** | When a MongoDB collection's document structure changes over time — new fields appear, old ones disappear |
| **Soft Delete** | Marking a record as deleted (with a flag) instead of physically removing it — preserves history and referential integrity |
| **BSON** | Binary JSON — MongoDB's internal document format with extra types like ObjectId, Date, Decimal128 |
| **Medallion Architecture** | The Bronze/Silver/Gold layered data lake pattern where each layer adds more quality and aggregation |
| **Upsert** | Insert if not exists, update if exists — essential for idempotent Silver layer writes |
| **updateLookup** | A MongoDB Change Stream option that fetches and includes the full post-update document in every update event |
