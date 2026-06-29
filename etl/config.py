import os
from dotenv import load_dotenv

load_dotenv()  # loads .env file from the project directory

# ── PostgreSQL (source — used only by seed_mongo.py) ─────────────────
DB_CONFIG = {
    "host":     "localhost",
    "port":     5432,
    "dbname":   "sales_db",
    "user":     "postgres",
    "password": os.getenv("PG_PASSWORD", "postgres"),
}

# ── MongoDB ───────────────────────────────────────────────────────────
MONGO_URI   = os.getenv("MONGO_URI", "mongodb://localhost:27017/?replicaSet=rs0")
MONGO_DB    = "sales_db"
COLLECTIONS = ["customers", "products", "orders", "order_items", "payments"]

# ── Kafka ─────────────────────────────────────────────────────────────
KAFKA_BROKERS           = os.getenv("KAFKA_BROKERS", "localhost:9092")
KAFKA_GROUP_ID          = "elt-pipeline-consumers"
KAFKA_TOPICS            = [f"mongo.{MONGO_DB}.{c}" for c in COLLECTIONS]
KAFKA_AUTO_OFFSET_RESET = "earliest"

# ── Data lake paths ───────────────────────────────────────────────────
BASE_DIR   = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
BRONZE_DIR = os.path.join(BASE_DIR, "data_lake", "bronze")
SILVER_DIR = os.path.join(BASE_DIR, "data_lake", "silver")
GOLD_DIR   = os.path.join(BASE_DIR, "data_lake", "gold")

# ── DuckDB ────────────────────────────────────────────────────────────
DUCKDB_PATH = os.path.join(BASE_DIR, "analytics.duckdb")

# ── Checkpoints ───────────────────────────────────────────────────────
CHECKPOINT_DIR    = os.path.join(BASE_DIR, "checkpoints")
OFFSET_FILE       = os.path.join(CHECKPOINT_DIR, "kafka_offsets.json")
RESUME_TOKEN_FILE = os.path.join(CHECKPOINT_DIR, "mongo_resume_tokens.json")

# ── Snowflake (optional) ──────────────────────────────────────────────
SNOWFLAKE_ACCOUNT   = os.getenv("SNOWFLAKE_ACCOUNT", "")
SNOWFLAKE_USER      = os.getenv("SNOWFLAKE_USER", "")
SNOWFLAKE_PASSWORD  = os.getenv("SNOWFLAKE_PASSWORD", "")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SNOWFLAKE_DATABASE  = os.getenv("SNOWFLAKE_DATABASE", "SALES_DW")
SNOWFLAKE_SCHEMA    = os.getenv("SNOWFLAKE_SCHEMA", "GOLD")
USE_SNOWFLAKE       = os.getenv("USE_SNOWFLAKE", "false").lower() == "true"

# ── Vector embeddings ─────────────────────────────────────────────────
EMBEDDING_MODEL = os.getenv("EMBEDDING_MODEL", "all-MiniLM-L6-v2")
PG_VECTOR_DIM   = int(os.getenv("PG_VECTOR_DIM", "384"))

# ── PostgreSQL schemas (one per medallion layer, visible in Metabase) ──
PG_SCHEMA_SILVER = "silver"   # customers, products, orders, order_items, payments, vectors
PG_SCHEMA_GOLD   = "gold"     # customer_metrics, product_metrics, monthly_sales
PG_SCHEMA_CDC    = "cdc"      # kafka_events
