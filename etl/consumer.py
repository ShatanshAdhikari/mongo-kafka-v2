"""
Kafka consumer — reads events from all 5 MongoDB topics, normalizes
them into a flat envelope dict, and flushes to Bronze Parquet.

Run modes:
  python consumer.py               # continuous (Ctrl+C to stop)
  python consumer.py --batch       # run for 60 s then exit
  python consumer.py --batch --timeout 120
"""
import argparse
import json
import logging
import os
import re
import time
from datetime import datetime, timezone

import pandas as pd
from kafka import KafkaConsumer

from etl.checkpoints import save_kafka_offsets
from etl.config import (
    BRONZE_DIR,
    KAFKA_AUTO_OFFSET_RESET,
    KAFKA_BROKERS,
    KAFKA_GROUP_ID,
    KAFKA_TOPICS,
    MONGO_DB,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [CONSUMER] %(message)s")
log = logging.getLogger(__name__)

BATCH_SIZE     = 100   # flush after this many events
FLUSH_INTERVAL = 10    # or after this many seconds


def parse_kafka_message(raw_bytes: bytes) -> dict | None:
    """
    Parse raw Kafka message bytes into a normalized event envelope.
    Returns None for unparseable or administrative events.
    """
    try:
        outer = json.loads(raw_bytes.decode("utf-8"))
        # The connector wraps the event in {"schema": ..., "payload": "<json string>"}
        raw_payload = outer.get("payload", outer)
        event = json.loads(raw_payload) if isinstance(raw_payload, str) else raw_payload
    except (json.JSONDecodeError, UnicodeDecodeError):
        log.warning("Skipping unparseable Kafka message")
        return None

    op_type = event.get("operationType", "")

    if op_type in ("drop", "rename", "dropDatabase"):
        log.warning("Administrative event '%s' — skipping", op_type)
        return None

    if op_type == "invalidate":
        log.warning("Invalidate event — connector will restart the change stream")
        return None

    try:
        cluster_time = (
            event.get("clusterTime", {})
                 .get("$timestamp", {})
                 .get("t", 0)
        )
        if cluster_time:
            event_ts = datetime.fromtimestamp(cluster_time, tz=timezone.utc).isoformat()
        else:
            event_ts = datetime.now(timezone.utc).isoformat()

        full_doc    = event.get("fullDocument")
        update_desc = event.get("updateDescription") or {}

        return {
            "event_id":       event.get("_id", {}).get("_data", ""),
            "operation_type": op_type,
            "cluster_time":   cluster_time,
            "event_ts":       event_ts,
            "document_key":   json.dumps(event.get("documentKey", {})),
            "full_document":  json.dumps(full_doc) if full_doc is not None else None,
            "updated_fields": json.dumps(update_desc.get("updatedFields")) if update_desc.get("updatedFields") else None,
            "removed_fields": json.dumps(update_desc.get("removedFields")) if update_desc.get("removedFields") else None,
            "collection":     event.get("ns", {}).get("coll", ""),
        }
    except Exception as exc:
        log.warning("Failed to build event envelope: %s", exc)
        return None


def flush_to_bronze(event_buffer: list) -> None:
    """Write buffered events to Bronze Parquet, partitioned by collection and date."""
    if not event_buffer:
        return

    by_collection: dict[str, list] = {}
    for ev in event_buffer:
        by_collection.setdefault(ev["collection"], []).append(ev)

    date_str = datetime.now(timezone.utc).strftime("%Y-%m-%d")
    ts       = int(time.time())

    for collection, events in by_collection.items():
        out_dir = os.path.join(BRONZE_DIR, collection, f"date={date_str}")
        os.makedirs(out_dir, exist_ok=True)
        out_path = os.path.join(out_dir, f"events_{ts}.parquet")
        pd.DataFrame(events).to_parquet(out_path, index=False)
        log.info("Flushed %d %s events -> %s", len(events), collection, out_path)


def run_consumer(
    batch_mode: bool = False,
    batch_timeout_seconds: int = 60,
    auto_transform_interval: int = 0,
) -> None:
    consumer = KafkaConsumer(
        *KAFKA_TOPICS,
        bootstrap_servers=KAFKA_BROKERS,
        group_id=KAFKA_GROUP_ID,
        auto_offset_reset=KAFKA_AUTO_OFFSET_RESET,
        enable_auto_commit=False,
        value_deserializer=None,    # raw bytes — we parse manually
    )

    log.info("Consumer started. Topics: %s", KAFKA_TOPICS)
    if batch_mode:
        log.info("Batch mode: drain until empty or %ds timeout", batch_timeout_seconds)
    if auto_transform_interval > 0:
        log.info("Auto-transform: every %ds", auto_transform_interval)

    event_buffer: list = []
    last_flush = time.time()
    last_transform = time.time()
    start_time = time.time()

    try:
        while True:
            if batch_mode and is_kafka_drained(consumer):
                log.info("Kafka fully drained — batch complete")
                break
            if batch_mode and (time.time() - start_time) >= batch_timeout_seconds:
                log.info("Batch timeout reached")
                break

            records = consumer.poll(timeout_ms=1000)

            for _tp, messages in records.items():
                for message in messages:
                    parsed = parse_kafka_message(message.value)
                    if parsed:
                        event_buffer.append(parsed)

            should_flush = (
                len(event_buffer) >= BATCH_SIZE
                or (event_buffer and (time.time() - last_flush) >= FLUSH_INTERVAL)
            )

            if should_flush:
                flush_to_bronze(event_buffer)
                consumer.commit()
                _save_positions(consumer)
                event_buffer.clear()
                last_flush = time.time()

                if auto_transform_interval > 0 and (time.time() - last_transform) >= auto_transform_interval:
                    from etl.transform import run_transform
                    from etl.load import run_load
                    run_transform()
                    run_load()
                    last_transform = time.time()

    except KeyboardInterrupt:
        log.info("Interrupted by user")
    finally:
        if event_buffer:
            flush_to_bronze(event_buffer)
            consumer.commit()
        consumer.close()
        log.info("Consumer closed")


def is_kafka_drained(consumer: KafkaConsumer) -> bool:
    assignment = consumer.assignment()
    if not assignment:
        return False
    for tp in assignment:
        end_offset = consumer.end_offsets([tp])[tp]
        current    = consumer.position(tp)
        if current < end_offset:
            return False
    return True


def _save_positions(consumer: KafkaConsumer) -> None:
    offsets: dict = {}
    for tp in consumer.assignment():
        try:
            offsets.setdefault(tp.topic, {})[tp.partition] = consumer.position(tp)
        except Exception:
            pass
    if offsets:
        save_kafka_offsets(offsets)


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--batch",   action="store_true")
    parser.add_argument("--timeout", type=int, default=60)
    args = parser.parse_args()
    run_consumer(batch_mode=args.batch, batch_timeout_seconds=args.timeout)
