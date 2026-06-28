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
| `config.py` | Add `EMBEDDING_MODEL`, `PG_VECTOR_DIM` |
| `connector_config.json` | Atlas URI; `startup.mode: copy_existing`; `errors.tolerance: none` |
| `docker-compose.yml` | Comment out mongo services; add pgvector postgres + volume |
| `requirements.txt` | Add `pgvector>=0.3.0`, `sentence-transformers>=2.7.0` |
| `load.py` | Add `SILVER_TABLES`, `_sentence_model`, `load_postgres_silver()`, `_setup_vector_schema()`, `load_postgres_vectors()`, update `run_load()` |

**NOT changed:** `consumer.py`, `transform.py`, `main.py`, `schema_handler.py`, `checkpoints.py`, `seed_mongo.py`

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

## Pending Work

- [ ] Update `.env` with Atlas URI + embedding vars
- [ ] Update `config.py` with `EMBEDDING_MODEL`, `PG_VECTOR_DIM`
- [ ] Update `connector_config.json` (Atlas URI + startup.mode + errors.tolerance)
- [ ] Update `docker-compose.yml` (comment out mongo; add pgvector postgres)
- [ ] Update `requirements.txt` (pgvector, sentence-transformers)
- [ ] Update `load.py` (Silver tables + pgvector functions)
- [ ] Verify: end-to-end insert in Atlas → appears in `customers` + `customers_vectors`

## Quick Commands

```bash
# Start services
docker compose up -d --build

# Check connector
curl http://localhost:8083/connectors/mongo-sales-source/status

# Run pipeline
python main.py

# Near real-time (streaming + auto-transform every 5 min)
python main.py --streaming --auto-transform 300
```

## Reference Files

- `AGENT.md` — full step-by-step V2 implementation with code snippets
- `CONTEXT.md` — original architecture spec, race condition rules, schema specs
- `fixes.md` — lag analysis and near real-time upgrade fixes
- `pipeline_lag_analysis.md` — detailed root cause analysis for XUNO lag
- `mongodb_kafka_pipeline.md` — architecture guide, NoSQL→SQL challenges, glossary
- `PROJECT_DOCUMENTATION.md` — build history, errors hit and fixed, Metabase setup