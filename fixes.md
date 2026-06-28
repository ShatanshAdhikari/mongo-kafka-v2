# Pipeline Fixes — Near Real-Time Upgrade

---

## Current State

The pipeline is **already real-time from MongoDB to Kafka**. The CDC connector and Kafka topics receive events within ~1 second of a MongoDB write. The bottleneck is everything after Kafka — Bronze → Silver → Gold → Snowflake runs as a batch triggered by a daily cron, creating up to 24 hours of lag.

```
MongoDB → Kafka         ← already real-time (~1s)
Kafka → Bronze          ← batch (60s window, once daily)
Bronze → Silver → Gold  ← batch (triggered after consumer)
Gold → Snowflake        ← batch (triggered after transform)
```

---

## Fix 1: Connector Config (`connector_config.json`)

### 1a. Change `startup.mode` from `"latest"` to `"copy_existing"`

**Current:**
```json
"startup.mode": "latest"
```

**Fixed:**
```json
"startup.mode": "copy_existing"
```

**Why:** `"latest"` means every time the Kafka Connect worker or connector restarts (crash, redeploy, Docker restart), it abandons its resume token and starts watching from the current moment. All events between the last successful position and the restart are permanently lost — they never enter Kafka and cannot be recovered by re-running the cron. `"copy_existing"` resumes from the stored resume token so no events are lost across restarts.

---

### 1b. Change `errors.tolerance` from `"all"` to `"none"`

**Current:**
```json
"errors.tolerance": "all"
```

**Fixed:**
```json
"errors.tolerance": "none"
```

**Why:** `"all"` silently discards any event the connector fails to process — no retry, no dead-letter queue, no alert. Events are permanently lost. `"none"` causes the connector to fail loudly, making data loss visible and recoverable.

---

### Full fixed `connector_config.json`

```json
{
  "name": "mongo-sales-source",
  "config": {
    "connector.class": "com.mongodb.kafka.connect.MongoSourceConnector",
    "tasks.max": "1",
    "connection.uri": "mongodb://mongo:27017/?replicaSet=rs0",
    "database": "sales_db",
    "collection": "",
    "topic.prefix": "mongo",
    "change.stream.full.document": "updateLookup",
    "publish.full.document.only": "false",
    "output.format.value": "json",
    "output.json.formatter": "com.mongodb.kafka.connect.source.json.formatter.SimplifiedJson",
    "startup.mode": "copy_existing",
    "errors.tolerance": "none",
    "errors.log.enable": "true",
    "document.id.strategy": "com.mongodb.kafka.connect.source.producer.id.BsonOidProducerIdStrategy"
  }
}
```

---

## Fix 2: Decouple Consumer From Transform+Load (`consumer.py`, `main.py`)

### The Problem

The consumer and the transform+load are coupled in the same process. Running the consumer longer delays the Snowflake write by the same amount. In batch mode, the 60-second window cannot drain 24 hours of Kafka backlog in a single cron run.

### The Fix — `--auto-transform` flag in streaming mode

Add a periodic transform+load trigger inside the streaming consumer loop. While the consumer runs continuously and drains Kafka into Bronze, it automatically fires the downstream layers every N seconds.

**Add to `consumer.py`:**

```python
TRANSFORM_EVERY_N_FLUSHES = 10   # trigger downstream after every 10 Bronze flushes

# inside run_consumer(), add at the top:
from transform import run_transform
from load import run_load

flush_count = 0
last_transform = time.time()

# inside the flush block, after consumer.commit():
flush_count += 1
if flush_count >= TRANSFORM_EVERY_N_FLUSHES:
    run_transform()
    run_load()
    flush_count = 0
```

**Add to `main.py` — new `--auto-transform` flag:**

```python
parser.add_argument("--auto-transform", type=int, default=0,
                    help="In streaming mode, run transform+load every N seconds (0 = disabled)")
```

**Updated streaming block in `main.py`:**

```python
if args.streaming:
    print("[MODE] Streaming — consumer runs until Ctrl+C")
    run_consumer(batch_mode=False, auto_transform_interval=args.auto_transform)
```

---

## Fix 3: Replace Fixed Timeout With Lag-Based Drain (`consumer.py`)

### The Problem

The consumer stops after a fixed 60-second window regardless of how many events remain in Kafka. After a day of accumulation, 60 seconds is not enough to drain the backlog. Events carry over to the next run, and the queue grows over time.

### The Fix

In batch mode, drain Kafka until the lag on all partitions reaches 0, rather than stopping after a fixed time.

```python
def is_kafka_drained(consumer: KafkaConsumer) -> bool:
    for tp in consumer.assignment():
        end_offset = consumer.end_offsets([tp])[tp]
        current    = consumer.position(tp)
        if current < end_offset:
            return False
    return True
```

Use this as the exit condition in batch mode instead of (or in addition to) the timeout.

---

## Resulting Latency by Configuration

| Mode | Latency | Configuration |
|---|---|---|
| Current (broken) | ~24 hours | Daily cron, 60s window, `startup.mode: latest` |
| Daily cron (fixed) | ~24 hours max | Daily cron, lag-based drain, `startup.mode: copy_existing` |
| Near real-time | ~5 minutes | `--streaming` + `--auto-transform 300` |
| Near real-time (aggressive) | ~100 seconds | `--streaming` + transform every 10 flushes |
| True real-time | <10 seconds | Requires replacing Bronze Parquet with Snowpipe or a Kafka-native Snowflake connector — architectural change |

---

## Recommended Setup (Near Real-Time, ~5 Minutes)

Run two processes:

```
# Process 1 — always running (consumer, never exits)
python main.py --streaming --auto-transform 300

# Process 2 — fallback cron every 15 minutes (in case Process 1 is down)
python main.py --transform-only
```

This gives ~5-minute end-to-end latency from MongoDB change to Snowflake with no architectural changes — only the three files above need to be modified.

---

## Fix Summary

| Fix | File | Line | Change |
|---|---|---|---|
| Stop losing events on restart | `connector_config.json` | 13 | `startup.mode: "latest"` → `"copy_existing"` |
| Stop silent event drops | `connector_config.json` | 15 | `errors.tolerance: "all"` → `"none"` |
| Decouple consumer from transform+load | `consumer.py`, `main.py` | — | Add `--auto-transform` periodic trigger |
| Drain Kafka fully, not by time | `consumer.py` | 32 | Replace fixed timeout with lag-based exit |
