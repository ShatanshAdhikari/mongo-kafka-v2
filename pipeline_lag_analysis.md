# Pipeline Lag Analysis — XUNO / MONGO_KAFKA

---

## Q1: The XUNO project has a cron job running at 1 PM daily but data is still incomplete. Why?

There are multiple compounding causes — not just one.

### Cause 1: `startup.mode: "latest"` — the most damaging setting (`connector_config.json:13`)

```json
"startup.mode": "latest"
```

Every time the Kafka Connect worker or the connector restarts (crash, redeploy, Docker restart), it **abandons its resume token and starts watching from the current moment**. All events that occurred between the last successful resume token and the restart are permanently gone from Kafka — they never made it into Bronze. No amount of re-running the cron recovers them.

This is the most likely root cause of the specific "1 day old" gap. If the connector restarted at any point yesterday, everything between the restart and the 1 PM cron run today is silently missing.

**Fix:** Use `"startup.mode": "timestamp"` with a fallback timestamp, or store and pass the resume token explicitly.

---

### Cause 2: 60-second batch window can't drain 24 hours of Kafka backlog (`consumer.py:32`)

```python
BATCH_SIZE     = 100
FLUSH_INTERVAL = 10    # flush every 10 seconds
```

With a cron at 1 PM, 24 hours of events accumulate in Kafka before each run. The consumer runs for only 60 seconds (default `--timeout 60`). It commits offsets after each flush, so unprocessed events carry over to the next day. But now the next run has 24 hours of new events plus yesterday's leftover. The queue grows; data always lags by roughly one cron period.

This creates the exact "1 day old data not reflected" pattern — each run processes approximately what arrived the day before, not the current day.

---

### Cause 3: `errors.tolerance: "all"` silently drops events (`connector_config.json:15`)

```json
"errors.tolerance": "all"
```

Any event the MongoDB Kafka Connector fails to serialize or deliver is silently discarded — no retry, no dead-letter queue. `errors.log.enable: true` writes to a log inside the container, but the data is permanently lost from the pipeline.

---

### Cause 4: `updateLookup` race → null `full_document` silently skipped (`transform.py:78`)

```python
"change.stream.full.document": "updateLookup"
```

When a document is updated, the connector fetches the full document from MongoDB. If the document is deleted in the milliseconds between the update event and the lookup, `full_document` comes back `null`. In `transform.py:78`, any event without a `full_document` is silently skipped:

```python
else:
    continue  # update events with null full_document are dropped
```

Fast update-then-delete sequences disappear from the pipeline entirely.

---

### Cause 5: Streaming mode never runs transform or load (`main.py:31-32`)

```python
if args.streaming:
    run_consumer(batch_mode=False)
    # run_transform() and run_load() are never called
```

If the consumer runs continuously in `--streaming` mode, Bronze files grow but Silver, Gold, and Snowflake are never updated.

---

### Summary Table

| Cause | File | Effect |
|---|---|---|
| `startup.mode: "latest"` | `connector_config.json:13` | Permanent data loss on connector restart |
| 60s batch window | `consumer.py:32`, `main.py:43` | 24h event backlog processed ~1 day behind |
| `errors.tolerance: "all"` | `connector_config.json:15` | Events silently dropped, unrecoverable |
| `updateLookup` null doc | `transform.py:78` | Fast update+delete events silently skipped |
| Streaming ≠ full pipeline | `main.py:31-32` | Consumer-only run never reaches Snowflake |

---

## Q2: Is the 24-hour lag generic or can it be fixed?

It is **entirely fixable**. The 24-hour lag is not inherent to the architecture — it is caused by specific implementation choices that can each be changed independently.

### What's Actually Causing the Lag

Three independent decisions compound into 24 hours:

1. **Cron fires once a day** — at most one pipeline run per 24 hours
2. **Batch window is only 60 seconds** — each run only processes a fraction of the 24-hour backlog
3. **Consumer and transform+load are coupled** — running the consumer longer delays the Snowflake write by the same amount

None of these are architectural constraints. They are configuration and design choices.

---

### The Fix: Decouple the Consumer From the Transform+Load

The pipeline already has the right flag for this — it just isn't being used correctly.

**Current wrong setup (cron at 1 PM):**
```
1 PM: consumer runs 60s → transform → load → exit
      (next 23h 59m: nothing runs, Kafka backlog grows)
```

**Fixed setup:**
```
Always running:  python main.py --streaming         # consumer only, never exits
Every 15 min:    python main.py --transform-only    # transform + load, no consumer
```

The consumer runs continuously, draining Kafka into Bronze in near-real-time. The separate cron fires every 15–30 minutes to push Bronze → Silver → Gold → Snowflake. Data latency drops from 24 hours to ~15–30 minutes with no code changes — just a scheduling change.

---

### For Even Lower Latency

Modify the streaming consumer to auto-trigger transform+load after every N flushes (`consumer.py`):

```python
TRANSFORM_EVERY_N_FLUSHES = 10  # trigger downstream after every 10 Bronze writes

flush_count = 0

# inside the flush block:
flush_to_bronze(event_buffer)
consumer.commit()
flush_count += 1

if flush_count >= TRANSFORM_EVERY_N_FLUSHES:
    run_transform()
    run_load()
    flush_count = 0
```

This gives end-to-end latency of roughly `FLUSH_INTERVAL × TRANSFORM_EVERY_N_FLUSHES` = 10s × 10 = ~100 seconds from MongoDB change to Snowflake. No cron needed at all.

---

### Additional Fixes to Apply Alongside

| Fix | Location | Why |
|---|---|---|
| `startup.mode: "latest"` → `"copy_existing"` | `connector_config.json:13` | Stops losing events on connector restart |
| `errors.tolerance: "all"` → `"none"` | `connector_config.json:15` | Events stop being silently dropped |
| Fixed `--timeout 60` → drain until Kafka lag = 0 | `main.py` | Consumer should fully drain backlog, not run for a fixed time |

The lag is a scheduling and coupling problem, not a fundamental limitation. The Kafka + CDC architecture was designed precisely to enable near-real-time pipelines — the current setup just isn't taking advantage of it.
