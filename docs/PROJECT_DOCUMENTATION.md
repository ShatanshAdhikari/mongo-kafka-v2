# MongoDB + Kafka ELT Pipeline — Project Documentation

## Table of Contents
1. [What We Built](#1-what-we-built)
2. [Full Architecture](#2-full-architecture)
3. [Infrastructure Setup](#3-infrastructure-setup)
4. [Files and What They Do](#4-files-and-what-they-do)
5. [How the Pipeline Runs](#5-how-the-pipeline-runs)
6. [Errors We Hit and How We Fixed Them](#6-errors-we-hit-and-how-we-fixed-them)
7. [Metabase Setup](#7-metabase-setup)
8. [Q&A — Questions Asked During the Build](#8-qa--questions-asked-during-the-build)

---

## 1. What We Built

An **event-driven ELT pipeline** that extends an existing batch pipeline (in `DATA_ENG`).

**Starting point:** 5 tables in PostgreSQL (`customers`, `products`, `orders`, `order_items`, `payments`)

**End result:** A real-time capable pipeline where:
- MongoDB is the **live data source**
- Kafka **captures every change** (insert, update, delete) automatically
- Data flows through a **Bronze → Silver → Gold** medallion architecture
- Gold data is loaded into **PostgreSQL** and **DuckDB** for Metabase dashboards
- Metabase has **two database connections**: PostgreSQL (processed analytics) and MongoDB (live raw data)

---

## 2. Full Architecture

```
PostgreSQL (one-time seed only)
    │
    └── seed_mongo.py ──────────────────────────────► MongoDB (sales_db)
                                                           │
                                                    5 live collections:
                                                    customers, products,
                                                    orders, order_items,
                                                    payments
                                                           │
                                               Kafka Connect (CDC)
                                               MongoDB Source Connector
                                               watches for every change
                                                           │
                                                    Kafka Topics
                                              mongo.sales_db.customers
                                              mongo.sales_db.products
                                              mongo.sales_db.orders
                                              mongo.sales_db.order_items
                                              mongo.sales_db.payments
                                                           │
                                                     consumer.py
                                                           │
                                              Bronze Parquet (data_lake/bronze/)
                                              Partitioned by collection + date
                                                           │
                                                    transform.py
                                                           │
                                    ┌──────────────────────┴──────────────────────┐
                                    │                                             │
                             Silver Parquet                                 Gold Parquet
                             (cleaned, flat)                              (aggregated metrics)
                             customers_clean                             customer_metrics
                             products_clean                              product_metrics
                             orders_clean                                monthly_sales
                             order_items_clean
                             payments_clean
                                                                               │
                                                                         load.py
                                                                               │
                                                          ┌────────────────────┼────────────────────┐
                                                          │                    │                    │
                                                    DuckDB              PostgreSQL             kafka_events
                                                  analytics.duckdb     Gold tables            (all Bronze
                                                                                               events as a
                                                                                               single table)
                                                                               │
                                                                          Metabase
                                                                    Sales Analytics schema
```

---

## 3. Infrastructure Setup

### Docker Services (`docker-compose.yml`)

| Service | Image | Port | Purpose |
|---|---|---|---|
| `mongo` | mongo:7.0 | 27017 | MongoDB with Replica Set (`rs0`) — required for Change Streams |
| `zookeeper` | cp-zookeeper:7.6.0 | 2181 | Kafka coordination |
| `kafka` | cp-kafka:7.6.0 | 9092 | Kafka broker |
| `kafka-connect` | custom (Dockerfile) | 8083 | Kafka Connect with MongoDB Source Connector |

### Two Kafka Listeners
Kafka needs two listeners because host machine and Docker containers use different hostnames:
- `PLAINTEXT://localhost:9092` — for scripts running on the host (consumer.py, etc.)
- `PLAINTEXT_INTERNAL://kafka:29092` — for Docker-internal services (kafka-connect)

### MongoDB Replica Set
Change Streams require MongoDB to run as a Replica Set. After starting Docker:
```bash
docker exec -it mongo mongosh --eval "rs.initiate({_id:'rs0', members:[{_id:0,host:'mongo:27017'}]})"
```
The hostname must be `mongo:27017` (not `localhost`) so Kafka Connect can reach it internally.

### MongoDB Kafka Connector
Installed via Dockerfile (curl download, not confluent-hub internet install):
```dockerfile
FROM confluentinc/cp-kafka-connect:7.6.0
RUN curl -sL "https://hub-downloads.confluent.io/..." -o /tmp/mongodb-connector.zip && \
    confluent-hub install --no-prompt /tmp/mongodb-connector.zip
```
Registered via `connector_config.json`:
```json
{
  "connector.class": "com.mongodb.kafka.connect.MongoSourceConnector",
  "connection.uri": "mongodb://mongo:27017/?replicaSet=rs0",
  "database": "sales_db",
  "change.stream.full.document": "updateLookup"
}
```
`updateLookup` is critical — it fetches the full document on every update, not just the changed fields.

---

## 4. Files and What They Do

| File | Purpose |
|---|---|
| `docker-compose.yml` | Spins up MongoDB, Zookeeper, Kafka, Kafka Connect |
| `Dockerfile` | Builds kafka-connect image with MongoDB connector pre-installed |
| `connector_config.json` | Registers the MongoDB Source Connector with Kafka Connect |
| `.env` | Credentials (never commit to git) — PG password, Mongo URI, Kafka brokers |
| `config.py` | Central config — loads `.env`, defines all paths and settings |
| `seed_mongo.py` | One-time script — reads PostgreSQL tables, inserts into MongoDB |
| `consumer.py` | Kafka consumer — reads events from all 5 topics, writes to Bronze Parquet |
| `transform.py` | Bronze → Silver (clean) → Gold (aggregate) |
| `load.py` | Gold → DuckDB, Gold → PostgreSQL, Bronze → kafka_events table |
| `main.py` | Orchestrator — runs consumer + transform + load in sequence |
| `schema_handler.py` | Utility — flattens nested docs, normalizes BSON types, enforces schemas |
| `checkpoints.py` | Saves Kafka consumer offsets so pipeline can resume from last position |
| `run_pipeline.bat` | Windows batch file to run the full pipeline with one click |
| `requirements.txt` | Python dependencies |

### Data Lake Structure
```
data_lake/
├── bronze/
│   ├── customers/date=2026-06-26/events_1234567890.parquet
│   ├── products/date=2026-06-26/events_...parquet
│   ├── orders/...
│   ├── order_items/...
│   └── payments/...
├── silver/
│   ├── customers_clean.parquet
│   ├── products_clean.parquet
│   ├── orders_clean.parquet
│   ├── order_items_clean.parquet
│   └── payments_clean.parquet
└── gold/
    ├── customer_metrics.parquet
    ├── product_metrics.parquet
    └── monthly_sales.parquet
```

---

## 5. How the Pipeline Runs

### One-time setup (done once)
```bash
docker compose up -d --build          # start infrastructure
# initialize replica set (see section 3)
python seed_mongo.py                   # populate MongoDB from PostgreSQL
curl -X POST http://localhost:8083/connectors -H "Content-Type: application/json" -d @connector_config.json
# register the Kafka connector
```

### Ongoing — process new events
```bash
python main.py
# or double-click run_pipeline.bat
```
This runs:
1. `consumer.py` (batch mode, 60s) — reads new Kafka events → Bronze Parquet
2. `transform.py` — Bronze → Silver → Gold
3. `load.py` — Gold → DuckDB + PostgreSQL, Bronze → kafka_events

### Adding new data (triggers the pipeline)
Insert/update/delete directly in MongoDB. Kafka Connect picks it up automatically.
Then run `python main.py` to process and push to Metabase.

### Kafka Message Format
Messages arrive as a double-wrapped JSON:
```json
{"schema": {...}, "payload": "{\"operationType\": \"insert\", \"fullDocument\": {...}, ...}"}
```
The `payload` is a **JSON string inside JSON** — must be parsed twice.

---

## 6. Errors We Hit and How We Fixed Them

| Error | Root Cause | Fix |
|---|---|---|
| `kafka-connect` container crashed on start | Missing `CONNECT_REST_ADVERTISED_HOST_NAME` env var | Added it to docker-compose.yml |
| Kafka Connect couldn't reach Kafka | Only `localhost:9092` listener existed; Docker containers need internal hostname | Added `PLAINTEXT_INTERNAL://kafka:29092` listener |
| MongoDB plugin failed to install | `confluent-hub` couldn't reach internet from inside Docker (Java HTTP blocked) | Switched to `curl` download in Dockerfile |
| Wrong plugin name | Used `mongodb/kafka-connector` | Correct name: `mongodb/kafka-connect-mongodb` |
| Replica set hostname mismatch | Initialized with `localhost:27017`; Kafka Connect needs `mongo:27017` | Re-initialized replica set with `rs.reconfig()` |
| `seed_mongo.py` failed to connect | pymongo discovered `mongo:27017` from replica set config, can't resolve from host | Added `directConnection=true` to URI |
| Wrong PostgreSQL password | Default assumed `postgres`; actual password is `shatansh` | Created `.env` file with real credentials |
| Consumer wrote empty/wrong events | Parser treated the outer `schema/payload` wrapper as the event | Fixed with double-parse: parse outer JSON, then parse `payload` string |
| Consumer group at end of topics | Previous bad run committed offsets to latest position | Reset with `kafka-consumer-groups --reset-offsets --to-earliest` |
| Duplicate column names in Silver | `_id` and `customer_id` both existed after rename | Drop original ID column before renaming `_id` |

---

## 7. Metabase Setup

Metabase runs on **http://localhost:3000** (separate Docker container, started independently).

### Two database connections

**1. PostgreSQL — "Sales Analytics"**
- Already connected from previous batch pipeline project
- Shows: `customer_metrics`, `product_metrics`, `monthly_sales`, `kafka_events`
- Data updates when you run `python main.py`

**2. MongoDB — "MongoDB Live"**
- Added in this session
- Required network fix first: Metabase was on `bridge` network, MongoDB was on `mongo_kafka_default`
- Fix: `docker network connect mongo_kafka_default metabase`
- Connection string used: `mongodb://mongo:27017/sales_db?directConnection=true`
- Shows: all 5 live collections — data updates in real time as MongoDB changes

### What to query where

| Question | Use |
|---|---|
| Monthly revenue trend | PostgreSQL → `monthly_sales` |
| Top products by revenue | PostgreSQL → `product_metrics` |
| Customer order history | PostgreSQL → `customer_metrics` |
| All change events log | PostgreSQL → `kafka_events` |
| Live document for a specific customer | MongoDB → `customers` |
| Filter customers by city (nested field) | MongoDB → `customers`, filter `address.city` |
| Real-time insert verification | MongoDB — appears instantly |

---

## 8. Q&A — Questions Asked During the Build


---

**Q: Should the Mongo URI use `localhost` or the Docker hostname?**

It depends on **who is connecting**:
- **Your Python scripts** (running on your machine) → use `localhost:27017`
- **Kafka Connect** (running inside Docker) → uses `mongo:27017` (Docker service name)

That's why `connector_config.json` has `mongo:27017` but your `.env` and `seed_mongo.py` use `localhost:27017`.

---

**Q: How is this pipeline handling Kafka events?**

1. MongoDB Kafka Connector watches all 5 collections for changes via MongoDB Change Streams
2. Every insert/update/delete becomes a Kafka message on a topic (one topic per collection)
3. `consumer.py` subscribes to all 5 topics, reads messages, and writes them as Parquet files to the Bronze layer
4. Each Bronze file is partitioned by collection and date
5. `transform.py` reads Bronze, resolves the latest state per document (handles out-of-order events), and builds Silver + Gold
6. `load.py` pushes Gold to PostgreSQL for Metabase

---

**Q: We're importing from MongoDB to Metabase and it's PostgreSQL right? So is the database we made yesterday the same information?**

Yes — the PostgreSQL database (`sales_db`) that Metabase connects to is the **same database** that was seeded from PostgreSQL in the previous project. The Gold tables (`customer_metrics`, `product_metrics`, `monthly_sales`) are written into it by `load.py`. Metabase reads from these Gold tables for dashboards and charts.

---

**Q: For the Kafka events — do we need a MongoDB connected database in Metabase?**

No. `kafka_events` is loaded into **PostgreSQL** by `load.py` (it reads all Bronze Parquet files and writes them as a single flat table). So you query `kafka_events` through your existing PostgreSQL connection in Metabase — no MongoDB connection needed for it.

---

**Q: For adding new rows — are we querying into Postgres which is then flattened and loaded to MongoDB which is then loaded to Metabase MongoDB?**

No — that's backwards. The correct flow is:

- **One-time only:** PostgreSQL → `seed_mongo.py` → MongoDB (to give MongoDB its initial data)
- **Ongoing:** New data goes **directly into MongoDB** (not via PostgreSQL)
- **Then:** MongoDB → Kafka → Bronze → Silver → Gold → PostgreSQL Gold tables → Metabase

PostgreSQL is no longer the source after the initial seed. MongoDB is the live source of truth going forward.

---

**Q: Is the MongoDB Live table in Metabase the same data that feeds the Sales Analytics schema?**

Yes — same data, two different views:

| | MongoDB Live | Sales Analytics (PostgreSQL) |
|---|---|---|
| Source | MongoDB directly | Processed Gold tables |
| Updates when | You insert into MongoDB (instant) | You run `python main.py` |
| What you see | Raw documents, nested fields | Aggregated business metrics |

MongoDB Live is the **raw feed**. Sales Analytics is the **processed dashboard view** of the same underlying data.

---

**Q: Is the data in Sales Analytics reflected in real time?**

No. Sales Analytics only updates when you run `python main.py`. The pipeline is **on-demand/batch**, not continuous.

The architecture supports near-real-time (the Kafka consumer is always listening), but the transform + load step must be triggered manually. To make it automatic, you would need to schedule `python main.py` to run on a timer (e.g., every 5 minutes via Windows Task Scheduler).

MongoDB Live in Metabase IS real-time because Metabase queries MongoDB directly — no pipeline step needed.

---

---

**Q: How do I check if data is loading into Metabase when I query/add/update in MongoDB Atlas?**

The pipeline flow is:
```
MongoDB Atlas change → Kafka CDC (~1s) → run pipeline → PostgreSQL → Metabase refresh
```

**To verify end-to-end:**
1. Make a change in Atlas — go to Browse Collections → `sales_db.products` → edit any document
2. Run the pipeline: `python main.py`
3. Run the monitor script to confirm the change arrived in PostgreSQL:
   ```bash
   python scripts/monitor.py
   ```
   The "Latest products in Silver" section will show the updated row.
4. Open Metabase and click **Refresh** on your dashboard — the change will appear.

**For continuous updates without manual trigger**, run streaming mode:
```bash
python main.py --streaming --auto-transform 60
```
This keeps the consumer running and automatically triggers transform + load every 60 seconds. Any change made in Atlas will appear in Metabase within ~60 seconds.

The `monitor.py` script shows:
- Row counts across all tables (Silver, Gold, pgvector, kafka_events)
- The last 5 Kafka events received (collection, operation type, timestamp)
- The latest rows in the products Silver table

---

**Q: How do I know if pgvector is helping in boosting the query speed?**

pgvector provides two things: **semantic search** (finding similar items by meaning, not exact text) and **HNSW indexing** (fast approximate nearest-neighbour lookup at scale).

**Semantic search demo** — run:
```bash
python scripts/monitor.py --search "wireless headphones"
```
This encodes the query into a 384-dimension vector using `all-MiniLM-L6-v2` and finds the most similar products by cosine distance. Even though "headphones" doesn't exist in the database, it returns the closest match:
```
0.4119  Wireless Mouse      Electronics   $29.99
0.2179  Mechanical Keyboard Electronics   $89.99
```
A standard SQL `LIKE '%headphones%'` would return zero rows. That's the semantic understanding pgvector enables.

**How to check if the HNSW index is being used** — the monitor prints the query plan:
```
-> Seq Scan on products_vectors  (actual time=0.007..0.013 rows=15)
   Execution Time: 0.059 ms
```
Currently it shows a **sequential scan** — this is correct and expected. PostgreSQL's planner automatically skips indexes on small tables because scanning 15 rows sequentially is faster than traversing an index tree. The HNSW index activates automatically once the table reaches ~1,000+ rows, where it gives a 10–100x speedup over brute-force vector search.

**To run a semantic similarity search directly in PostgreSQL:**
```sql
SELECT product_name, category, price,
       round((1 - (embedding <=> '[...vector...]'::vector))::numeric, 4) AS similarity
FROM products_vectors
ORDER BY embedding <=> '[...vector...]'::vector
LIMIT 10;
```

**The cosine distance operator `<=>` is provided by pgvector.** Without pgvector this query would not be possible at all — standard PostgreSQL has no vector type or distance operators. The HNSW index (`idx_products_vectors_hnsw`) will make this query fast at scale without changing the query syntax.

---

## Key Commands Reference

```bash
# Start infrastructure
docker compose up -d --build

# Check all containers running
docker ps

# Seed MongoDB (one time only)
python seed_mongo.py

# Register Kafka connector (one time only)
curl -X POST http://localhost:8083/connectors -H "Content-Type: application/json" -d @connector_config.json

# Check connector status
curl http://localhost:8083/connectors/mongo-source/status

# Run the full pipeline (process new events → update Metabase)
python main.py

# Reset Kafka offsets (if consumer read wrong data)
docker exec kafka kafka-consumer-groups --bootstrap-server localhost:9092 \
  --group mongo-kafka-pipeline --reset-offsets --to-earliest --all-topics --execute

# Connect Metabase to MongoDB network (one time)
docker network connect mongo_kafka_default metabase

# Stop everything
docker compose down
```
