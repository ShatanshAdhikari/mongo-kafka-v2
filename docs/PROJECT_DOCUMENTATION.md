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
9. [Semantic Search API](#9-semantic-search-api)
10. [Pipeline Dashboard](#10-pipeline-dashboard)
11. [Running Everything Together — Step by Step](#11-running-everything-together--step-by-step)
12. [POC & Production Guide](poc.md)
13. [What's Left To Do](#13-whats-left-to-do)

---

## 1. What We Built

An **event-driven ELT pipeline** (V2) with semantic search for admin-side queries. See [poc.md](poc.md) for the problem statement, validated assumptions, and production guide.

| Component | Description |
|---|---|
| **CDC pipeline** | MongoDB Atlas → Kafka → Bronze Parquet → Silver → Gold, fully event-driven |
| **Silver layer in PostgreSQL** | Clean, flat tables: `customers`, `products`, `orders`, `order_items`, `payments` |
| **Gold layer in PostgreSQL** | Aggregated metrics: `customer_metrics`, `product_metrics`, `monthly_sales` |
| **CDC audit log** | `kafka_events` — full log of every MongoDB change event |
| **pgvector** | 384-dim embeddings for products and customers, HNSW cosine index |
| **Semantic Search API** | FastAPI at `localhost:8000` — autocomplete + semantic search + browser UI |
| **Pipeline Dashboard** | FastAPI at `localhost:8001` — MongoDB CRUD, pipeline runner with live log, Kafka event feed, semantic search, Metabase sync |
| **Metabase** | Three schema groups: `silver`, `gold`, `cdc` |
| **Monitor script** | `scripts/monitor.py` — row counts, recent events, semantic search CLI |

---

## 2. Full Architecture

```
seed_atlas.py (one-time) ──────────────────────────► MongoDB Atlas (cloud)
                                                           │
                                                    5 collections:
                                                    customers, products,
                                                    orders, order_items,
                                                    payments
                                                           │
                                               Kafka Connect (CDC)
                                               MongoDB Source Connector
                                               (startup.mode: copy_existing)
                                                           │
                                                    Kafka Topics
                                              mongo.sales_db.customers
                                              mongo.sales_db.products
                                              mongo.sales_db.orders
                                              mongo.sales_db.order_items
                                              mongo.sales_db.payments
                                                           │
                                                     consumer.py
                                                (lag-based drain + auto-transform)
                                                           │
                                              Bronze Parquet (data_lake/bronze/)
                                              Partitioned by collection + date
                                              Immutable — never deleted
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
                          ┌────────────────────┬──────────┴──────────┬────────────────────┐
                          │                    │                      │                    │
                       DuckDB          PostgreSQL              PostgreSQL            PostgreSQL
                   analytics.duckdb   schema: gold           schema: silver         schema: cdc
                                      customer_metrics        customers              kafka_events
                                      product_metrics         products
                                      monthly_sales           orders
                                                              order_items
                                                              payments
                                                              products_vectors (pgvector)
                                                              customers_vectors (pgvector)
                                                                      │
                                                             FastAPI Search API
                                                             localhost:8000
                                                             - Autocomplete (ILIKE)
                                                             - Semantic search (pgvector)
                                                             - Browser UI
                                                                      │
                                                                 Metabase
                                                         silver / gold / cdc schemas
```

---

## 3. Infrastructure Setup

### Docker Services (`docker/docker-compose.yml`)

| Service | Image | Port | Purpose |
|---|---|---|---|
| `zookeeper` | cp-zookeeper:7.6.0 | 2181 | Kafka coordination |
| `kafka` | cp-kafka:7.6.0 | 9092 | Kafka broker |
| `kafka-connect` | custom (Dockerfile) | 8083 | Kafka Connect with MongoDB Source Connector |
| `postgres` | pgvector/pgvector:pg15 | 5432 | PostgreSQL with pgvector extension |

MongoDB runs on **MongoDB Atlas** (cloud) — no local mongo container in V2.

Start with:
```bash
docker compose -f docker/docker-compose.yml --env-file .env up -d --build
```
The `--env-file .env` flag is required because the compose file is in the `docker/` subfolder.

### Two Kafka Listeners
Kafka needs two listeners because host machine and Docker containers use different hostnames:
- `PLAINTEXT://localhost:9092` — for scripts running on the host (`consumer.py`, etc.)
- `PLAINTEXT_INTERNAL://kafka:29092` — for Docker-internal services (`kafka-connect`)

### PostgreSQL Schemas
Three schemas separate the medallion layers — visible as distinct groups in Metabase:

| Schema | Tables | Purpose |
|---|---|---|
| `silver` | customers, products, orders, order_items, payments, products_vectors, customers_vectors | Cleaned source data + embeddings |
| `gold` | customer_metrics, product_metrics, monthly_sales | Aggregated business metrics |
| `cdc` | kafka_events | Full audit log of every MongoDB change event |

### MongoDB Kafka Connector
Registered via `scripts/register_connector.py`. Key settings in `connector_config.json`:
```json
{
  "connector.class": "com.mongodb.kafka.connect.MongoSourceConnector",
  "connection.uri": "<Atlas +srv URI>",
  "database": "sales_db",
  "collection": "",
  "startup.mode": "copy_existing",
  "errors.tolerance": "none",
  "change.stream.full.document": "updateLookup"
}
```
- `collection: ""` — watches all collections in `sales_db`
- `startup.mode: copy_existing` — backfills existing documents on first run
- `updateLookup` — fetches the full document on every update, not just changed fields

### pgvector
Two vector tables live in the `silver` schema:
- `products_vectors` — 384-dim embeddings of `product_name + category + price`
- `customers_vectors` — 384-dim embeddings of `first_name + last_name + email + city`

Both have HNSW cosine indexes for fast approximate nearest-neighbour search at scale:
```sql
CREATE INDEX idx_products_vectors_hnsw
ON silver.products_vectors USING hnsw (embedding vector_cosine_ops);
```

---

## 4. Files and What They Do

### Pipeline core (`etl/`)
| File | Purpose |
|---|---|
| `etl/config.py` | Central config — loads `.env`, defines all paths, schema names, Kafka settings |
| `etl/consumer.py` | Kafka consumer — reads events, writes Bronze Parquet; lag-based drain + auto-transform |
| `etl/transform.py` | Bronze → Silver (clean per collection) → Gold (aggregated metrics) |
| `etl/load.py` | Silver/Gold → PostgreSQL (3 schemas), Gold → DuckDB, Bronze → kafka_events |
| `etl/schema_handler.py` | Flattens nested BSON docs, normalizes types, enforces Silver schemas |
| `etl/checkpoints.py` | Saves Kafka offsets to disk so pipeline resumes from last position |

### Scripts (`scripts/`)
| File | Purpose |
|---|---|
| `scripts/seed_atlas.py` | One-time: reads Silver Parquet, inserts into MongoDB Atlas |
| `scripts/register_connector.py` | Registers Kafka connector with Kafka Connect REST API |
| `scripts/monitor.py` | Shows row counts, recent events, semantic search CLI (`--search`) |
| `scripts/connector_config.json` | Connector settings — Atlas URI, startup mode, error tolerance |

### API (`api/`)
| File | Purpose |
|---|---|
| `api/search_api.py` | FastAPI app — autocomplete, semantic search endpoints, browser UI at `/` |

### Infrastructure (`docker/`)
| File | Purpose |
|---|---|
| `docker/docker-compose.yml` | Zookeeper, Kafka, Kafka Connect, PostgreSQL (pgvector) |
| `docker/Dockerfile` | Builds kafka-connect image with MongoDB connector pre-installed |

### Root
| File | Purpose |
|---|---|
| `main.py` | Orchestrator — `--streaming`, `--auto-transform`, `--transform-only` flags |
| `.env` | Credentials — never commit to git |
| `requirements.txt` | Python dependencies |
| `run_pipeline.bat` | One-click Windows batch runner |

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

**Q: When should I use Batch, Transform Only, and Streaming?**

**Batch** — the default, everyday mode.
> You insert 3 new customers and update 2 products in the Data Manager, then want to see those changes reflected in Metabase dashboards.

```
Run Batch → consumes the Kafka events → Bronze → Silver → Gold → PostgreSQL
```
Use this whenever you've made changes in MongoDB and want them fully propagated end-to-end.

```bash
python main.py --timeout 60
```

**Transform Only** — when Bronze already has the data.
> The pipeline crashed halfway through after consuming Kafka (Bronze files written, but Silver/Gold never ran). Or you manually edited a Silver Parquet file to fix bad data and want to reload PostgreSQL without re-consuming Kafka.

```
Run Transform Only → skips Kafka → reads existing Bronze → Silver → Gold → PostgreSQL
```
Use this to re-run the transform/load steps without touching Kafka offsets. Nothing new gets consumed from Kafka.

```bash
python main.py --transform-only
```

**Streaming** — continuous monitoring / near real-time.
> You're demoing the pipeline live and want Metabase to reflect MongoDB changes within minutes rather than manually running Batch each time. Or you're watching for a high volume of incoming events over a long period.

```
Streaming → stays connected to Kafka indefinitely → Bronze on every flush
            (+ auto-transform every N seconds if enabled → Silver → Gold → PostgreSQL)
```
Use this when you want the consumer running continuously. Without `--auto-transform`, it only writes Bronze — you'd still need to run Batch or Transform Only afterward to get data into Silver/Gold.

```bash
python main.py --streaming --auto-transform 300   # transform every 5 minutes
```

**Quick rule of thumb:**
- Made a change in MongoDB → **Batch**
- Pipeline failed mid-run / re-run transform only → **Transform Only**
- Want live/continuous ingestion → **Streaming** with `--auto-transform` enabled

---

**Q: Why does Sync Metabase button exist if data already appears in Metabase automatically?**

There are two different things Metabase syncs:

**Data (automatic, always live)** — Metabase queries PostgreSQL directly when you open a dashboard or question. New rows in existing tables appear immediately — no button needed.

**Schema (what the button does)** — Metabase caches its own internal metadata about your database: table names, column names, field types, and filter values. This cache only updates when a schema sync runs. The button is needed when:
- You add a **new table** to PostgreSQL — Metabase won't know it exists until a schema sync
- You add a **new column** to an existing table — Metabase won't show it as a filter/grouping option
- You want to refresh **field value dropdowns** — e.g. a new product category added to the column's cache

In normal pipeline operation (adding rows to existing tables), the Sync Metabase button does nothing useful. It only matters when your PostgreSQL **structure** changes, not just the data inside it.

---

**Q: If I add a new collection to MongoDB, will it automatically appear in Metabase when I run the pipeline?**

No — each layer from Silver onward is hardcoded for the 5 existing collections:

| Layer | Behaviour | Why |
|---|---|---|
| **Kafka Connect** | ✅ Auto-picks up | `"collection": ""` in connector config watches all collections |
| **Consumer → Bronze** | ✅ Auto-writes | `flush_to_bronze()` routes by collection name dynamically |
| **Transform → Silver** | ❌ Blocked | `run_silver()` has hardcoded functions for only 5 collections |
| **Load → PostgreSQL** | ❌ Blocked | `SILVER_TABLES` in `load.py` is a hardcoded dict |
| **Metabase** | ❌ Blocked | Needs a schema sync to detect any new PostgreSQL table |

To fully add a new collection you need to:
1. Add a `clean_<collection>_from_events()` function in `etl/transform.py` and register it in `run_silver()`
2. Add an entry to `SILVER_TABLES` in `etl/load.py`
3. Click **Sync Metabase** so Metabase detects the new PostgreSQL table

---

## 9. Semantic Search API

A FastAPI application (`api/search_api.py`) exposes the pgvector embeddings over HTTP with a built-in browser UI.

### What it provides

| Feature | How it works |
|---|---|
| Autocomplete dropdown | As you type, calls `/autocomplete/products` — fast SQL `ILIKE` match, no ML |
| Semantic search | On submit, calls `/search/products` — encodes query with `all-MiniLM-L6-v2`, finds closest vectors via cosine distance |
| Browser UI | Served at `http://localhost:8000` — no separate frontend needed |
| Swagger docs | Auto-generated at `http://localhost:8000/docs` |

### Endpoints

| Endpoint | Description |
|---|---|
| `GET /` | Browser search UI with autocomplete |
| `GET /health` | Returns `{"status": "ok", "model": "all-MiniLM-L6-v2"}` |
| `GET /autocomplete/products?q=Wire` | Fast prefix suggestions (ILIKE, no ML) |
| `GET /autocomplete/customers?q=John` | Fast prefix suggestions for customers |
| `GET /search/products?q=wireless+headphones&limit=5` | Semantic product search |
| `GET /search/customers?q=john+seattle&limit=5` | Semantic customer search |

### How autocomplete and semantic search differ

- **Autocomplete** (`/autocomplete/...`) — pure SQL, runs in <5ms. Matches names that *contain* your typed characters. Used for the dropdown suggestions as you type.
- **Semantic search** (`/search/...`) — ML-powered, runs in ~50–100ms. Finds results by *meaning*, not exact text. "wireless headphones" returns "Wireless Mouse" even though headphones don't exist in the database.

### Start the API

```bash
python -m uvicorn api.search_api:app --reload --port 8000
```

Then open `http://localhost:8000` in your browser.

### Using the UI

1. Select **Products** or **Customers** tab
2. Start typing — a dropdown appears with matching names (autocomplete)
3. Pick a suggestion with arrow keys + Enter, or click it
4. Or finish typing freely and click **Search** for a full semantic search
5. Results show with a similarity percentage bar — higher means closer match

### curl examples

```bash
# Health check
curl http://localhost:8000/health

# Autocomplete (fast, as-you-type)
curl "http://localhost:8000/autocomplete/products?q=Wire"

# Semantic search
curl "http://localhost:8000/search/products?q=wireless+headphones&limit=5"
curl "http://localhost:8000/search/customers?q=john+seattle&limit=3"
```

---

## 10. Pipeline Dashboard

A unified FastAPI web UI (`api/dashboard_api.py`) that combines MongoDB data management, pipeline control, live event monitoring, and semantic search into a single browser interface.

### Start

```bash
python -m uvicorn api.dashboard_api:app --reload --port 8001
```

Then open `http://localhost:8001`.

### Pages

**Home**
- Pipeline architecture diagram showing all 9 stages: MongoDB Atlas → Kafka Connect → Kafka Topics → Consumer → Bronze Parquet → Transform → Silver/Gold → PostgreSQL → Metabase
- Green status dots on each stage pulse automatically when new Kafka events are detected
- Row count cards for all tables across `silver`, `gold`, and `cdc` schemas, auto-refreshed every 8 seconds
- Recent Kafka events table showing operation type, collection, document key, and changed fields

**Data Manager**
- Tabs for each of the 5 collections: Customers, Products, Orders, Order Items, Payments
- Reads live documents directly from MongoDB Atlas
- Insert new documents via a schema-appropriate form modal
- Edit existing documents — changes are sent as `$set` updates
- Delete documents with a confirmation prompt
- Each write to MongoDB triggers a Kafka change event automatically; the flow diagram dots pulse to confirm

**Pipeline Runner**
- Mode selector: three modes — see Q&A section for when to use each
  - **Batch** — consume Kafka for N seconds, then transform + load all layers (default)
  - **Transform Only** — skip consume, re-run transform + load from existing Bronze files
  - **Streaming** — continuous consumer with optional auto-transform interval
- Live SSE log console — streams `stdout` from `main.py` in real time, color-coded by stage
- Stage dots pulse as each phase of the pipeline runs

**Admin & Search**
- Row count breakdown by schema (Silver / Gold / CDC)
- Metabase sync button — calls the Metabase REST API to trigger a schema sync and rescan (requires `METABASE_URL`, `METABASE_USER`, `METABASE_PASSWORD`, `METABASE_DB_ID` in `.env`)
- Semantic search with typeahead autocomplete for Products and Customers, backed by the same pgvector engine as `search_api.py`

### API Endpoints

| Method | Endpoint | Description |
|---|---|---|
| `GET` | `/api/health` | Service status for API, PostgreSQL, MongoDB |
| `GET` | `/api/stats` | Row counts for all 9 tables across silver/gold/cdc |
| `GET` | `/api/kafka/events?limit=50` | Recent CDC events from `cdc.kafka_events` |
| `GET` | `/api/mongo/{collection}` | List documents from MongoDB Atlas |
| `POST` | `/api/mongo/{collection}` | Insert a new document |
| `PUT` | `/api/mongo/{collection}/{id}` | Update a document by `_id` |
| `DELETE` | `/api/mongo/{collection}/{id}` | Delete a document by `_id` |
| `GET` | `/api/pipeline/run?mode=batch&timeout=60` | SSE stream of pipeline stdout |
| `GET` | `/api/search/products?q=...` | Semantic product search |
| `GET` | `/api/search/customers?q=...` | Semantic customer search |
| `GET` | `/api/autocomplete/products?q=...` | Fast ILIKE prefix suggestions |
| `GET` | `/api/autocomplete/customers?q=...` | Fast ILIKE prefix suggestions |
| `POST` | `/api/metabase/sync` | Trigger Metabase schema sync + rescan |

### Relationship to search_api.py

`search_api.py` (port 8000) remains a standalone semantic search API. The dashboard (`dashboard_api.py`, port 8001) re-implements the same search logic internally and adds MongoDB CRUD, pipeline execution, and system monitoring on top. Both can run simultaneously.

---

## 11. Running Everything Together — Step by Step

### Prerequisites (one-time setup)
These steps only need to be done once on a fresh machine.

**Step 1 — Start Docker infrastructure**
```bash
docker compose -f docker/docker-compose.yml --env-file .env up -d --build
```
This starts: Zookeeper, Kafka, Kafka Connect, PostgreSQL (pgvector).

**Step 2 — Verify containers are running**
```bash
docker ps
```
You should see: `zookeeper`, `kafka`, `kafka-connect`, `postgres`.

**Step 3 — Register the Kafka connector**
```bash
python scripts/register_connector.py
```
This connects the MongoDB Atlas source to Kafka topics. Only needed once (or after a full Docker teardown).

**Step 4 — Verify the connector is running**
```bash
curl http://localhost:8083/connectors/mongo-sales-source/status
```
State should be `RUNNING`.

**Step 5 — Seed MongoDB Atlas** *(skip if Atlas already has data)*
```bash
python scripts/seed_atlas.py
```

---

### Daily workflow (every time you work on the project)

**Step 1 — Start Docker** *(if not already running)*
```bash
docker compose -f docker/docker-compose.yml --env-file .env up -d
```

**Step 2 — Run the pipeline** (consume Kafka events → transform → load into PostgreSQL)
```bash
python main.py
```
Or for continuous mode that auto-transforms every 60 seconds:
```bash
python main.py --streaming --auto-transform 60
```

**Step 3 — Verify data loaded correctly**
```bash
python scripts/monitor.py
```
Shows row counts across all Silver, Gold, and CDC tables.

**Step 4 — Start the Pipeline Dashboard** *(recommended — includes search, CRUD, and pipeline runner)*
```bash
python -m uvicorn api.dashboard_api:app --reload --port 8001
```

Go to `http://localhost:8001` in your browser.

**Step 5 — Start the standalone Search API** *(optional — only needed if using search_api.py directly)*
```bash
python -m uvicorn api.search_api:app --reload --port 8000
```

**Step 6 — Open Metabase** *(optional)*

Go to `http://localhost:3000`. Click **Admin → Databases → Sales Analytics → Sync database schema now** if tables are missing.

---

### All services at a glance

| Service | URL | Started by |
|---|---|---|
| Kafka Connect API | `http://localhost:8083` | Docker |
| PostgreSQL | `localhost:5432` | Docker |
| Pipeline Dashboard | `http://localhost:8001` | `uvicorn api.dashboard_api:app --port 8001` |
| Semantic Search UI | `http://localhost:8000` | `uvicorn api.search_api:app --port 8000` |
| Swagger / API docs | `http://localhost:8000/docs` | `uvicorn api.search_api:app --port 8000` |
| Metabase | `http://localhost:3000` | Separate Docker container |

---

## 13. What's Left To Do

### High priority

**Dynamic collection support**
The pipeline currently hard-codes 5 collections (`customers`, `products`, `orders`, `order_items`, `payments`). If a new collection is created in MongoDB it will not flow through automatically.
- `etl/consumer.py` — switch from fixed topic list to regex pattern subscription (`^mongo\.sales_db\..+`)
- `etl/transform.py` — add `clean_generic_from_events(collection)` fallback for unknown collections; update `run_silver()` to scan Bronze dir; update `run_gold()` to passthrough unknown Silver files to Gold as-is
- `etl/load.py` — make `load_postgres_silver()` and `load_postgres()` scan Silver/Gold dirs dynamically instead of reading from hardcoded `SILVER_TABLES` / `GOLD_TABLES` dicts

**Metabase dashboards**
Tables are visible in Metabase under the `silver`, `gold`, and `cdc` schemas but no charts or dashboards have been built yet.
- Build a revenue dashboard using `gold.monthly_sales`
- Build a top products chart using `gold.product_metrics`
- Build a customer table using `silver.customers`
- Build an event log view using `cdc.kafka_events`

**Dashboard / Search API startup**
Both APIs must be started manually each session. Neither has a persistent process.
- Add Windows Task Scheduler entries to start `uvicorn api.dashboard_api:app --port 8001` and `uvicorn api.search_api:app --port 8000` on login
- Or add both to a `run_all.bat` startup script

---

### Medium priority

**`seed_mongo.py` deprecation**
`scripts/seed_mongo.py` targets a local Docker MongoDB and no longer works with Atlas. It has been replaced by `scripts/seed_atlas.py` but still exists and may cause confusion.
- Delete `scripts/seed_mongo.py` or add a deprecation notice at the top

**Snowflake integration**
`load.py` has `load_snowflake()` implemented but never tested. The `USE_SNOWFLAKE` flag in `.env` is set to `false`.
- Add Snowflake credentials to `.env`
- Set `USE_SNOWFLAKE=true`
- Run `python main.py --transform-only` and verify Gold tables appear in Snowflake

**Scheduled pipeline run**
Currently the pipeline only runs when `python main.py` is triggered manually.
- Configure Windows Task Scheduler to run `python main.py` every 5–15 minutes
- Or run `python main.py --streaming --auto-transform 300` as a persistent background process

---

### Low priority (production hardening)

**Atlas Network Access**
MongoDB Atlas is currently accessible from `0.0.0.0/0` (any IP). This is fine for development but should be restricted before sharing with others.
- In Atlas → Network Access → replace `0.0.0.0/0` with your machine's IP or office CIDR

**Search API security**
The API at `localhost:8000` has no authentication. Anyone who can reach the port can query it.
- Add an API key header check in `api/search_api.py`
- Or restrict port 8000 in Windows Firewall to localhost only

**Search API response caching**
The same query re-encodes the vector on every request. Adding a simple in-memory cache would eliminate redundant ML inference for repeated queries.
- Use `functools.lru_cache` or a Redis cache keyed by `(tab, query_string)`

---

### Completed in this session ✓

| Item | Status |
|---|---|
| MongoDB Atlas URI | Done |
| Silver tables in PostgreSQL | Done |
| pgvector + HNSW index | Done |
| schema split: `silver` / `gold` / `cdc` | Done |
| `mongo_kafka_v2` schema dropped | Done |
| Near real-time `--auto-transform` flag | Done |
| Lag-based drain `is_kafka_drained()` | Done |
| `pytest tests/` — all 19 tests pass | Done |
| HF_TOKEN added to `.env` | Done |
| Semantic Search API (FastAPI) | Done |
| Autocomplete dropdown UI | Done |
| `scripts/monitor.py` | Done |
| `docs/poc.md` with production guide | Done |
| Pipeline Dashboard (`api/dashboard_api.py`) | Done |
| Documentation updated | Done |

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
