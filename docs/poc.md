# POC — Semantic Search for Admin Panel Queries

## Problem Statement

Admin panels doing product and customer lookups typically use SQL `LIKE` queries:
```sql
SELECT * FROM products WHERE product_name LIKE '%headphones%';
```
This has two hard limitations:
- Returns zero results if the user misspells or uses a related term ("headphone" vs "headphones", "wireless audio" vs "Bluetooth speaker")
- Gets slower as the table grows — `LIKE` with a leading wildcard cannot use a B-tree index

This POC validates whether **pgvector + sentence embeddings** can replace `LIKE` for admin search, and whether the full architecture from MongoDB Atlas → Kafka → PostgreSQL is fast enough to keep the search index fresh in near real-time.

---

## What Was Built

| Component | POC implementation |
|---|---|
| **CDC pipeline** | MongoDB Atlas → Kafka → Bronze Parquet → Silver → Gold, event-driven |
| **Silver layer** | Clean flat tables: `customers`, `products`, `orders`, `order_items`, `payments` |
| **Gold layer** | Aggregated metrics: `customer_metrics`, `product_metrics`, `monthly_sales` |
| **CDC audit log** | `kafka_events` — every MongoDB change event stored in PostgreSQL |
| **pgvector** | 384-dim embeddings for products and customers, HNSW cosine index |
| **Semantic Search API** | FastAPI at `localhost:8000` — autocomplete + semantic search + browser UI |
| **Metabase** | Three schema groups: `silver`, `gold`, `cdc` |
| **Monitor script** | `scripts/monitor.py` — row counts, recent events, semantic search CLI |

---

## Key Result

Searching "wireless headphones" against 15 products:

| Method | Result |
|---|---|
| `LIKE '%wireless headphones%'` | 0 rows |
| pgvector cosine similarity | Wireless Mouse (41.2% match), Mechanical Keyboard (22.8%), Webcam HD (18.0%) |

The model understood "wireless" and "electronics" as the connecting concept even though "headphones" doesn't exist in the database. This is the core capability being validated.

---

## Autocomplete vs Semantic Search

Two distinct mechanisms serve different UX moments:

| | Autocomplete | Semantic Search |
|---|---|---|
| Triggered | On each keystroke | On submit / Enter |
| Backend | SQL `ILIKE '%q%'` | pgvector `<=>` cosine distance |
| Latency | <5ms | ~50–100ms |
| Requires ML | No | Yes (encode query via SentenceTransformer) |
| Use case | "Did you mean X?" dropdown | "Find things related to X" results page |

---

## Validated Assumptions

- pgvector HNSW index is transparent — same SQL syntax, no application change needed at scale
- `all-MiniLM-L6-v2` (384 dims, ~90MB) is accurate enough for product/customer search and fast enough to run on CPU
- The full pipeline (Kafka → Bronze → Silver → Gold + embeddings) runs in ~13s for 5 collections / ~300 events
- Near real-time mode (`--streaming --auto-transform 60`) keeps search index <60s stale

---

## Limitations of This POC

- Embeddings are regenerated for all rows on every pipeline run (not incremental)
- No authentication on the search API
- HNSW index is not exercised at POC scale (15 products, 21 customers) — sequential scan is used; index activates at ~1,000+ rows
- Single-node everything — no failover, no replication
- Metabase schema sync is manual (click "Sync" after pipeline runs)

---

## Production Guide

### POC vs Production — Component Map

| POC (this project) | Production equivalent | Why change |
|---|---|---|
| Local Kafka (Docker) | **Confluent Cloud** or **Amazon MSK** | Managed, replicated, auto-scaled; no ops burden |
| Local PostgreSQL (Docker) | **Amazon RDS** / **Aurora PostgreSQL** / **Supabase** | Automated backups, failover, connection pooling |
| pgvector (local) | **pgvector on RDS** / **Supabase** / **Neon** | Same SQL interface, cloud-managed, HA |
| SentenceTransformer (in-process) | **Dedicated inference service** | See Embedding section below |
| FastAPI (`uvicorn --reload`) | **FastAPI on ECS/GKE behind a load balancer** | Multi-instance, auto-scaling, no single point of failure |
| Metabase (local Docker) | **Metabase Cloud** / **Grafana** / **Tableau** / **Power BI** | SSO, user management, access control |
| MongoDB Atlas (already cloud) | Keep — Atlas already production-grade | Add IP allowlist, VPC peering |
| `.env` file for secrets | **AWS Secrets Manager** / **HashiCorp Vault** | Centralized, audited, rotatable secrets |
| Manual `python main.py` | **Airflow** / **Prefect** / **AWS Step Functions** | Scheduled, monitored, retry logic, alerting |

---

### Semantic Search in Production

**Embedding generation**

In the POC, embeddings are generated inside `load.py` using `SentenceTransformer` on CPU. At scale this blocks the pipeline on every run.

Production approach:
- Move embedding generation to a **dedicated async worker** (Celery + Redis, or AWS Lambda)
- Trigger re-embedding only when a product or customer record actually changes, not on every run
- Use a **managed inference endpoint**:
  - Hugging Face Inference Endpoints — same model, hosted, no infra
  - AWS SageMaker endpoint — tighter AWS integration
  - OpenAI `text-embedding-ada-002` — higher quality, 1536 dims, paid per token

**pgvector at scale**

- Set `hnsw.ef_search = 100` for better recall (at the cost of slightly more compute)
- Partition `products_vectors` by category if the table exceeds 10M rows
- Use **PgBouncer** for connection pooling — vector queries hold connections longer than typical OLTP queries
- Consider **Qdrant** or **Weaviate** if you need multi-tenancy or filtering on metadata alongside vectors — they are purpose-built vector databases

**The search API**

```
POC:   uvicorn api.search_api:app --reload --port 8000

Prod:  gunicorn -w 4 -k uvicorn.workers.UvicornWorker api.search_api:app
       behind nginx → AWS ALB → ECS Fargate (2 tasks minimum)
```

Add in production:
- **Authentication** — JWT tokens or API keys (FastAPI supports both natively)
- **Rate limiting** — `slowapi` library, or handle at the API Gateway level
- **Caching** — Redis cache for frequent queries (same query → skip re-encoding)
- **Logging** — structured JSON logs to CloudWatch or Datadog; log query, latency, top result
- **Monitoring** — Prometheus `/metrics` endpoint with Grafana dashboard

---

### Pipeline in Production

**Kafka → Bronze**

- Run `--streaming --auto-transform 60` as a **long-running process** managed by `systemd` or as an ECS task
- Use **Kafka consumer groups** with multiple instances for parallel topic consumption
- Add **dead letter queue** — events that fail parsing go to a separate Kafka topic for inspection rather than being silently dropped

**Transform layer**

- Run transform as a **separate Airflow DAG** triggered after the consumer confirms a batch is flushed
- Use **dbt** for Silver → Gold transformations — SQL-based, version-controlled, testable
- Store Bronze/Silver/Gold Parquet in **S3** or **Azure Blob Storage** instead of local disk — enables multiple workers without filesystem conflicts

**Schema changes in MongoDB**

- Add a **schema registry** — track expected fields per collection
- Use `schema_handler.py`'s `enforce_schema()` in strict mode — alert when an unexpected field arrives instead of silently dropping it
- Run `pytest tests/` in CI on every connector config or transform change

---

### Security Hardening

| Area | POC state | Production action |
|---|---|---|
| MongoDB Atlas network | `0.0.0.0/0` (open) | Restrict to your VPC CIDR or specific IPs |
| PostgreSQL access | Local only | Put inside VPC; only app servers can reach it |
| Kafka | No auth | Enable SASL/SCRAM or mTLS on Confluent Cloud |
| Search API | No auth | Add API key header or JWT; enforce HTTPS via ALB |
| Secrets | `.env` file | Move to AWS Secrets Manager; inject at runtime |
| Embeddings | Stored as plain vectors | Vectors are not sensitive — no extra encryption needed |

---

### Cost Estimate (small company, ~1M events/month)

| Component | Managed option | Estimated monthly cost |
|---|---|---|
| Kafka | Confluent Cloud Basic | ~$50–100 |
| PostgreSQL + pgvector | RDS PostgreSQL db.t3.medium | ~$50 |
| Embedding inference | HuggingFace Inference Endpoint (CPU) | ~$40 |
| Search API hosting | ECS Fargate (0.25 vCPU, 0.5GB, 2 tasks) | ~$20 |
| Metabase | Metabase Cloud Starter | ~$85 |
| MongoDB Atlas | M10 cluster | ~$57 |
| **Total** | | **~$300–350/month** |

At this scale, the semantic search latency target is **<200ms end-to-end** (encode query + vector scan + return JSON). The HNSW index makes the PostgreSQL scan portion <10ms even at 1M+ rows.

---

### Migration Path from POC to Production

1. **Keep the same code** — `etl/`, `api/`, `scripts/` are environment-agnostic. Only `.env` values change.
2. **Swap `.env` values** — point `KAFKA_BROKERS`, `MONGO_URI`, `PG_*` at managed services.
3. **Move Parquet storage to S3** — change `BRONZE_DIR` / `SILVER_DIR` / `GOLD_DIR` in `config.py` to S3 paths; use `s3fs` or `pyarrow` S3 filesystem.
4. **Containerize the pipeline** — `Dockerfile` already exists for Kafka Connect; add one for `main.py` and `api/search_api.py`.
5. **Add CI** — GitHub Actions runs `pytest tests/` on every PR; blocks merges if tests fail.
6. **Deploy the search API** — push Docker image to ECR, deploy to ECS; point your admin panel at the ECS ALB URL instead of `localhost:8000`.
