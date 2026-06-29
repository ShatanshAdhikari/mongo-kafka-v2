# MONGO_KAFKA_V2 — Session Context

Read this file before making any code changes. Full spec is in AGENT.md and CONTEXT.md.

## What This Project Is

Event-driven ELT pipeline: MongoDB Atlas → Kafka → Bronze/Silver/Gold Parquet → DuckDB + PostgreSQL + Snowflake.
V2 of an original pipeline in `MONGO_KAFKA` (kept untouched as reference).

## Three V2 Upgrade Goals

1. **MongoDB Atlas** — swap local Docker MongoDB for Atlas `+srv` URI
2. **Silver tables in PostgreSQL** — `customers, products, orders, order_items, payments`
3. **pgvector cosine similarity** — `products_vectors, customers_vectors` with HNSW indexes

## Files That Need Changing (V2)

| File | What changes |
|---|---|
| `.env` | `MONGO_URI` → Atlas `+srv`; add `EMBEDDING_MODEL`, `PG_VECTOR_DIM` |
| `etl/config.py` | Add `EMBEDDING_MODEL`, `PG_VECTOR_DIM` |
| `scripts/connector_config.json` | Atlas URI; `startup.mode: copy_existing`; `errors.tolerance: none` |
| `docker/docker-compose.yml` | Comment out mongo services; add pgvector postgres + volume |
| `requirements.txt` | Add `pgvector>=0.3.0`, `sentence-transformers>=2.7.0` |
| `etl/load.py` | Add `SILVER_TABLES`, `_sentence_model`, `load_postgres_silver()`, `_setup_vector_schema()`, `load_postgres_vectors()`, update `run_load()` |

**NOT changed:** `etl/consumer.py`, `etl/transform.py`, `main.py`, `etl/schema_handler.py`, `etl/checkpoints.py`, `scripts/seed_mongo.py`

## Hard Rules

- Never modify `build_customer_metrics()`, `build_product_metrics()`, `build_monthly_sales()` in transform.py
- Never change Silver output column names
- Never use `enable_auto_commit=True` in KafkaConsumer
- Never delete Bronze files — they are immutable
- Never hard-delete from Silver — always soft delete (`_deleted=True`)
- Always commit Kafka offset AFTER `flush_to_bronze()` completes
- Always sort by `cluster_time` before groupby in `resolve_latest_state()`

## Key Specs

- **Connector:** `startup.mode: copy_existing`, `errors.tolerance: none` (see fixes.md)
- **Atlas URI format:** `mongodb+srv://kafka-pipeline:<PW>@<CLUSTER>.mongodb.net/?retryWrites=true&w=majority`
  - Do NOT add `replicaSet` or `ssl=true`
- **pgvector image:** `pgvector/pgvector:pg15` (not plain `postgres:15`)
- **Embedding model:** `all-MiniLM-L6-v2` (384 dimensions, ~90MB download on first run)

## Completed (2026-06-28)

- [x] `.env` — Atlas URI + embedding vars set
- [x] `etl/config.py` — `EMBEDDING_MODEL`, `PG_VECTOR_DIM` added
- [x] `scripts/connector_config.json` — Atlas URI, `startup.mode: copy_existing`, `errors.tolerance: none`
- [x] `docker/docker-compose.yml` — local mongo commented out, pgvector postgres added
- [x] `requirements.txt` — `pgvector>=0.3.0`, `sentence-transformers>=2.7.0` added
- [x] `etl/load.py` — `load_postgres_silver()`, `load_postgres_vectors()`, `_setup_vector_schema()` implemented
- [x] `scripts/seed_atlas.py` — Atlas-compatible seed script (reads Silver Parquet, no directConnection)
- [x] End-to-end pipeline verified: 21 customers, 15 products, 30 orders, 57 order_items, 30 payments in PostgreSQL + pgvector

## Pending Work

### High priority
- [ ] **Metabase** — reconnect to new pgvector PostgreSQL container (port 5432); add Silver tables to dashboards
- [ ] **Near real-time** — implement `--auto-transform` flag in `consumer.py` + `main.py` (see fixes.md Fix 2)
- [ ] **Lag-based drain** — replace fixed 60s timeout with `is_kafka_drained()` check in `consumer.py` (see fixes.md Fix 3)
- [ ] **Tests** — run `pytest tests/` to verify schema_handler, consumer, and integration tests still pass

### Low priority
- [ ] **`seed_mongo.py`** — deprecate or delete; replaced by `seed_atlas.py`
- [ ] **HF_TOKEN** — add to `.env` to silence Hugging Face unauthenticated warning and get higher rate limits
- [ ] **Snowflake** — set `USE_SNOWFLAKE=true` in `.env` and add credentials when ready to test that path
- [ ] **Scheduled run** — configure Task Scheduler or cron to run `python main.py` on a recurring interval
- [ ] **Production hardening** — restrict Atlas Network Access from `0.0.0.0/0` to specific IPs

## Quick Commands

```bash
# Start services (--env-file needed so PG_PASSWORD resolves from project root)
docker compose -f docker/docker-compose.yml --env-file .env up -d --build

# Check connector
curl http://localhost:8083/connectors/mongo-sales-source/status

# Register connector
python scripts/register_connector.py

# Seed Atlas from Silver Parquet
python scripts/seed_atlas.py

# Run pipeline
python main.py

# Near real-time (streaming + auto-transform every 5 min)
python main.py --streaming --auto-transform 300
```

## Reference Files

- `docs/AGENT.md` — full step-by-step V2 implementation with code snippets
- `docs/CONTEXT.md` — original architecture spec, race condition rules, schema specs
- `docs/fixes.md` — lag analysis and near real-time upgrade fixes
- `docs/pipeline_lag_analysis.md` — detailed root cause analysis for XUNO lag
- `docs/mongodb_kafka_pipeline.md` — architecture guide, NoSQL→SQL challenges, glossary
- `docs/PROJECT_DOCUMENTATION.md` — build history, errors hit and fixed, Metabase setup