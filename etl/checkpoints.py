import json
import os

from etl.config import CHECKPOINT_DIR, OFFSET_FILE, RESUME_TOKEN_FILE


def _ensure_dir() -> None:
    os.makedirs(CHECKPOINT_DIR, exist_ok=True)


def save_kafka_offsets(offsets: dict) -> None:
    """offsets = {"topic": {partition_int: offset_int}}"""
    _ensure_dir()
    serializable = {
        topic: {str(p): o for p, o in partitions.items()}
        for topic, partitions in offsets.items()
    }
    with open(OFFSET_FILE, "w") as f:
        json.dump(serializable, f)


def load_kafka_offsets() -> dict:
    if not os.path.exists(OFFSET_FILE):
        return {}
    with open(OFFSET_FILE) as f:
        raw = json.load(f)
    return {
        topic: {int(p): o for p, o in partitions.items()}
        for topic, partitions in raw.items()
    }


def save_resume_token(collection: str, token: dict) -> None:
    _ensure_dir()
    tokens = load_resume_tokens()
    tokens[collection] = token
    with open(RESUME_TOKEN_FILE, "w") as f:
        json.dump(tokens, f)


def load_resume_tokens() -> dict:
    if not os.path.exists(RESUME_TOKEN_FILE):
        return {}
    with open(RESUME_TOKEN_FILE) as f:
        return json.load(f)


def get_resume_token(collection: str) -> dict | None:
    return load_resume_tokens().get(collection)
