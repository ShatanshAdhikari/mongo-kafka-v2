# Agent Context: MongoDB Atlas + pgvector + Silver-to-PostgreSQL
## Project: `MONGO_KAFKA_V2`

This file documents the full context, rationale, and step-by-step process for the three-part upgrade to this pipeline.

**This upgrade is implemented in a new project folder `MONGO_KAFKA_V2` on the Desktop — the original `MONGO_KAFKA` folder is kept untouched as a reference.**

Read this before making any changes.

---

## What This Upgrade Does

| Goal | Why |
|---|---|
| MongoDB Atlas (cloud) | Company requires cloud MongoDB for admin panel access and monitoring |
| pgvector cosine similarity in PostgreSQL | Faster admin-side search/queries — lead's recommendation |
| Silver tables in PostgreSQL | CDC event source data must be queryable in PG, not just Gold aggregations |

---

## Current Architecture (Before Changes)

```
MongoDB (local Docker, sales_db)
    ↓ Change Stream via Kafka Connect
Kafka Topics (mongo.sales_db.customers/products/orders/order_items/payments)
    ↓ consumer.py
Bronze Parquet (data_lake/bronze/, partitioned by collection + date)
    ↓ transform.py
Silver Parquet (data_lake/silver/ — 5 clean tables, latest state per _id)
    ↓ transform.py
Gold Parquet (data_lake/gold/ — customer_metrics, product_metrics, monthly_sales)
    ↓ load.py
├── DuckDB (analytics.duckdb)
├── PostgreSQL (Gold tables + kafka_events table)
└── Snowflake (optional, USE_SNOWFLAKE=true)
```

**What PostgreSQL currently holds**: only Gold aggregations + raw Bronze `kafka_events`.
**What is missing from PostgreSQL**: the actual operational data (customers, products, orders, etc.) that arrived via Kafka CDC events.

---

## Target Architecture (After Changes)

```
MongoDB Atlas (cloud, sales_db)
    ↓ Change Stream via Kafka Connect (Atlas +srv URI)
Kafka Topics (unchanged)
    ↓ consumer.py (unchanged)
Bronze Parquet (unchanged)
    ↓ transform.py (unchanged)
Silver Parquet (unchanged)
    ↓ transform.py (unchanged)
Gold Parquet (unchanged)
    ↓ load.py (updated)
├── DuckDB (unchanged)
├── PostgreSQL
│   ├── Gold tables: customer_metrics, product_metrics, monthly_sales (existing)
│   ├── kafka_events: raw CDC Bronze events (existing)
│   ├── Silver tables: customers, products, orders, order_items, payments (NEW)
│   └── Vector tables: products_vectors, customers_vectors (NEW — pgvector)
└── Snowflake (unchanged)
```

---

## Step-by-Step Implementation

### Step 0 — Create MongoDB Atlas Cluster (manual)

1. Go to https://cloud.mongodb.com → sign in → New Project → Create Cluster
2. Tier: M0 (free) for dev, M10+ for production
3. Cloud provider: AWS/GCP/Azure, any region close to your Kafka host
4. **Database Access** (left nav) → Add New Database User:
   - Auth: Password
   - Username: `kafka-pipeline`
   - Password: generate a strong password
   - Role: `readWriteAnyDatabase`
5. **Network Access** (left nav) → Add IP Address:
   - Dev: `0.0.0.0/0` (allow all) — restrict later
   - Prod: add your Kafka Connect host's outbound IP
6. **Connect** → Drivers → Python → Copy the `mongodb+srv://` connection string
   - Format: `mongodb+srv://kafka-pipeline:<PASSWORD>@<CLUSTER>.mongodb.net/sales_db?retryWrites=true&w=majority`

---

### Step 1 — Update `.env`

```dotenv
# MongoDB — swap local URI for Atlas
MONGO_URI=mongodb+srv://kafka-pipeline:<PASSWORD>@<CLUSTER>.mongodb.net/sales_db?retryWrites=true&w=majority

# New: vector embedding config
EMBEDDING_MODEL=all-MiniLM-L6-v2
PG_VECTOR_DIM=384
```

---

### Step 2 — Update `connector_config.json`

Change only `connection.uri`. Everything else stays the same:

```json
{
  "name": "mongo-sales-source",
  "config": {
    "connector.class": "com.mongodb.kafka.connect.MongoSourceConnector",
    "tasks.max": "1",
    "connection.uri": "mongodb+srv://kafka-pipeline:<PASSWORD>@<CLUSTER>.mongodb.net/?retryWrites=true&w=majority",
    "database": "sales_db",
    "collection": "",
    "topic.prefix": "mongo",
    "change.stream.full.document": "updateLookup",
    "publish.full.document.only": "false",
    "output.format.value": "json",
    "output.json.formatter": "com.mongodb.kafka.connect.source.json.formatter.SimplifiedJson",
    "startup.mode": "latest",
    "errors.tolerance": "all",
    "errors.log.enable": "true",
    "document.id.strategy": "com.mongodb.kafka.connect.source.producer.id.BsonOidProducerIdStrategy"
  }
}
```

> Do NOT add `replicaSet` or `ssl=true` to the Atlas URI — both are inferred automatically from the `+srv` scheme by the MongoDB Kafka connector.

After saving, re-register the connector with Kafka Connect:
```bash
curl -X DELETE http://localhost:8083/connectors/mongo-sales-source
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  -d @connector_config.json
# Verify:
curl http://localhost:8083/connectors/mongo-sales-source/status
```

---

### Step 3 — Update `docker-compose.yml`

**3a. Comment out local MongoDB** (keep as dev fallback):
```yaml
# mongo:                         # commented out — using MongoDB Atlas
#   image: mongo:7.0
#   ...
# mongo-express:                 # commented out — using Atlas UI instead
#   ...
```

**3b. Update kafka-connect's `depends_on`:**
```yaml
kafka-connect:
  depends_on:
    - kafka          # remove 'mongo' from this list
```

**3c. Add PostgreSQL pgvector service:**
```yaml
  postgres:
    image: pgvector/pgvector:pg15
    container_name: postgres
    ports:
      - "5432:5432"
    environment:
      POSTGRES_DB: sales_db
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: ${PG_PASSWORD}
    volumes:
      - postgres_data:/var/lib/postgresql/data
    restart: unless-stopped
```

**3d. Add `postgres_data` to the `volumes:` section at the bottom.**

> If you already have a `postgres:15` container running with data: switching to `pgvector/pgvector:pg15` is safe — the volume is compatible. Run `docker rm postgres` then `docker compose up -d postgres`. The existing volume survives.

---

### Step 4 — Update `requirements.txt`

Add two lines:
```
pgvector>=0.3.0
sentence-transformers>=2.7.0
```

Then reinstall:
```bash
pip install -r requirements.txt
```

On first run, `sentence-transformers` downloads the `all-MiniLM-L6-v2` model (~90MB) to `~/.cache/huggingface/`. Subsequent runs use the cache.

---

### Step 5 — Update `config.py`

Add at the bottom (after existing vars):
```python
# ── Vector embeddings ─────────────────────────────────────────────────
EMBEDDING_MODEL = os.getenv("EMBEDDING_MODEL", "all-MiniLM-L6-v2")
PG_VECTOR_DIM   = int(os.getenv("PG_VECTOR_DIM", "384"))
```

---

### Step 6 — Update `load.py`

#### 6a. Update imports

Add `EMBEDDING_MODEL` and `PG_VECTOR_DIM` to the `from config import (...)` block.

#### 6b. Add constants after `GOLD_TABLES`

```python
SILVER_TABLES = {
    "customers":   "customers_clean.parquet",
    "products":    "products_clean.parquet",
    "orders":      "orders_clean.parquet",
    "order_items": "order_items_clean.parquet",
    "payments":    "payments_clean.parquet",
}

_sentence_model = None  # cached SentenceTransformer instance
```

#### 6c. Add `load_postgres_silver()`

Reads each Silver Parquet file and writes to PostgreSQL using `if_exists="replace"`.
Silver files contain fully resolved document state (latest per `_id`), so truncate+reload is correct.

```python
def load_postgres_silver() -> None:
    print("[LOAD] Loading Silver datasets into PostgreSQL...")
    c = DB_CONFIG
    engine = create_engine(
        f"postgresql+psycopg2://{c['user']}:{c['password']}@{c['host']}:{c['port']}/{c['dbname']}"
    )
    for table_name, filename in SILVER_TABLES.items():
        parquet_path = os.path.join(SILVER_DIR, filename)
        if not os.path.exists(parquet_path):
            print(f"  {table_name}: parquet not found — skipping")
            continue
        df = pd.read_parquet(parquet_path)
        df.to_sql(table_name, engine, if_exists="replace", index=False)
        print(f"  {table_name}: {len(df)} rows loaded")
    print("[LOAD] PostgreSQL silver tables updated.")
```

#### 6d. Add `_setup_vector_schema(cur)` (private DDL helper)

Creates pgvector extension, two vector tables, and HNSW cosine indexes. Uses `IF NOT EXISTS` throughout — safe to call on every pipeline run.

```python
def _setup_vector_schema(cur) -> None:
    cur.execute("CREATE EXTENSION IF NOT EXISTS vector")

    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS products_vectors (
            product_id   TEXT PRIMARY KEY,
            product_name TEXT,
            category     TEXT,
            price        NUMERIC,
            embedding    vector({PG_VECTOR_DIM})
        )
    """)
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_products_vectors_hnsw
        ON products_vectors USING hnsw (embedding vector_cosine_ops)
    """)

    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS customers_vectors (
            customer_id TEXT PRIMARY KEY,
            full_name   TEXT,
            email       TEXT,
            city        TEXT,
            embedding   vector({PG_VECTOR_DIM})
        )
    """)
    cur.execute("""
        CREATE INDEX IF NOT EXISTS idx_customers_vectors_hnsw
        ON customers_vectors USING hnsw (embedding vector_cosine_ops)
    """)
```

#### 6e. Add `load_postgres_vectors()`

Generates sentence embeddings and upserts into pgvector tables.

Key decisions:
- Uses `psycopg2` directly (not SQLAlchemy) because `pgvector.psycopg2.register_vector` is needed to adapt numpy arrays to the `vector` type
- Lazy-loads `SentenceTransformer` model once via `_sentence_model` global — avoids reloading 90MB on each `run_load()` call
- Batch encoding: `model.encode(text_list, batch_size=64)` — 10-50x faster than per-record
- Upserts via `execute_values` with `ON CONFLICT ... DO UPDATE` — safe to re-run

Embed text composition:
- **Products**: `"{product_name} {category} {price}"`
- **Customers**: `"{first_name} {last_name} {email} {city}"`

```python
def load_postgres_vectors() -> None:
    import psycopg2
    from psycopg2.extras import execute_values
    from pgvector.psycopg2 import register_vector
    from sentence_transformers import SentenceTransformer

    global _sentence_model
    print("[LOAD] Generating embeddings and loading pgvector tables...")

    products_path  = os.path.join(SILVER_DIR, "products_clean.parquet")
    customers_path = os.path.join(SILVER_DIR, "customers_clean.parquet")

    if not os.path.exists(products_path) and not os.path.exists(customers_path):
        print("  No Silver data found — skipping vector load.")
        return

    products  = pd.read_parquet(products_path)  if os.path.exists(products_path)  else pd.DataFrame()
    customers = pd.read_parquet(customers_path) if os.path.exists(customers_path) else pd.DataFrame()

    if _sentence_model is None:
        print(f"  Loading embedding model: {EMBEDDING_MODEL} ...")
        _sentence_model = SentenceTransformer(EMBEDDING_MODEL)
    model = _sentence_model

    if not products.empty:
        products["_embed_text"] = (
            products["product_name"].fillna("").astype(str) + " "
            + products["category"].fillna("").astype(str) + " "
            + products["price"].fillna(0).astype(str)
        )
        product_embeddings = model.encode(products["_embed_text"].tolist(), batch_size=64, show_progress_bar=False)

    if not customers.empty:
        customers["_embed_text"] = (
            customers["first_name"].fillna("").astype(str) + " "
            + customers["last_name"].fillna("").astype(str) + " "
            + customers["email"].fillna("").astype(str) + " "
            + customers["city"].fillna("").astype(str)
        )
        customer_embeddings = model.encode(customers["_embed_text"].tolist(), batch_size=64, show_progress_bar=False)

    c = DB_CONFIG
    conn = psycopg2.connect(
        host=c["host"], port=c["port"],
        dbname=c["dbname"], user=c["user"], password=c["password"],
    )
    register_vector(conn)

    with conn:
        with conn.cursor() as cur:
            _setup_vector_schema(cur)

            if not products.empty:
                execute_values(cur, """
                    INSERT INTO products_vectors (product_id, product_name, category, price, embedding)
                    VALUES %s
                    ON CONFLICT (product_id) DO UPDATE SET
                        product_name = EXCLUDED.product_name,
                        category     = EXCLUDED.category,
                        price        = EXCLUDED.price,
                        embedding    = EXCLUDED.embedding
                """, [
                    (str(row.product_id), row.product_name, row.category,
                     float(row.price) if pd.notna(row.price) else None, emb)
                    for row, emb in zip(products.itertuples(index=False), product_embeddings)
                ])
                print(f"  products_vectors: {len(products)} rows upserted")

            if not customers.empty:
                execute_values(cur, """
                    INSERT INTO customers_vectors (customer_id, full_name, email, city, embedding)
                    VALUES %s
                    ON CONFLICT (customer_id) DO UPDATE SET
                        full_name = EXCLUDED.full_name,
                        email     = EXCLUDED.email,
                        city      = EXCLUDED.city,
                        embedding = EXCLUDED.embedding
                """, [
                    (str(row.customer_id), f"{row.first_name} {row.last_name}",
                     row.email, row.city, emb)
                    for row, emb in zip(customers.itertuples(index=False), customer_embeddings)
                ])
                print(f"  customers_vectors: {len(customers)} rows upserted")

    conn.close()
    print("[LOAD] pgvector tables updated.")
```

#### 6f. Update `run_load()`

```python
def run_load() -> None:
    load_duckdb()
    load_postgres()           # Gold tables (existing)
    load_postgres_silver()    # Silver operational tables (NEW)
    load_postgres_vectors()   # pgvector cosine search (NEW)
    load_kafka_events()       # Raw CDC events (existing)
    if USE_SNOWFLAKE:
        load_snowflake()
```

---

## Admin Search Usage (After Implementation)

```python
from sentence_transformers import SentenceTransformer
import psycopg2
from pgvector.psycopg2 import register_vector

model = SentenceTransformer("all-MiniLM-L6-v2")
query_embedding = model.encode("blue running shoes").tolist()

conn = psycopg2.connect(host="localhost", port=5432, dbname="sales_db",
                        user="postgres", password="<PG_PASSWORD>")
register_vector(conn)

with conn.cursor() as cur:
    cur.execute("""
        SELECT product_id, product_name, category, price
        FROM products_vectors
        ORDER BY embedding <=> %s::vector
        LIMIT 10
    """, (query_embedding,))
    results = cur.fetchall()
```

The `<=>` operator is pgvector's cosine distance. HNSW index makes this sub-millisecond for the admin panel.

---

## Verification Checklist

- [ ] Atlas cluster responds: `python -c "from pymongo import MongoClient; print(MongoClient('mongodb+srv://...').admin.command('ping'))"`
- [ ] Kafka Connect shows `RUNNING`: `curl http://localhost:8083/connectors/mongo-sales-source/status`
- [ ] Silver tables in PG: `psql -d sales_db -c "SELECT COUNT(*) FROM customers;"`
- [ ] Vector tables in PG: `psql -d sales_db -c "SELECT COUNT(*) FROM products_vectors;"`
- [ ] Cosine search returns rows: `SELECT product_name FROM products_vectors ORDER BY embedding <=> '[0.1,...]'::vector LIMIT 3;`
- [ ] End-to-end: Insert a doc in Atlas → run `python main.py --transform-only` → verify new row appears in `customers` and `customers_vectors`

---

## Files Changed

| File | What Changes |
|---|---|
| `.env` | `MONGO_URI` → Atlas `+srv`; add `EMBEDDING_MODEL`, `PG_VECTOR_DIM` |
| `config.py` | Add `EMBEDDING_MODEL`, `PG_VECTOR_DIM` config vars |
| `connector_config.json` | `connection.uri` → Atlas URI |
| `docker-compose.yml` | Comment out mongo services; add pgvector postgres service + volume |
| `requirements.txt` | Add `pgvector>=0.3.0`, `sentence-transformers>=2.7.0` |
| `load.py` | Add `SILVER_TABLES`, `_sentence_model`, 4 new functions, update `run_load()` |

**Not changed**: `consumer.py`, `transform.py`, `main.py`, `schema_handler.py`, `checkpoints.py`, `seed_mongo.py`

---

## Known Constraints

- **`seed_mongo.py` is Atlas-incompatible**: it hardcodes `directConnection=true` which only works with a local replica set. To seed Atlas, manually import via Atlas UI or write a separate seed script using `MONGO_URI`.
- **Model download**: first `run_load()` call after install will download ~90MB from Hugging Face. Needs internet access.
- **Kafka Connect → Atlas**: the `kafka-connect` Docker container needs outbound internet to `*.mongodb.net:27017`. Verify your firewall/proxy allows this.