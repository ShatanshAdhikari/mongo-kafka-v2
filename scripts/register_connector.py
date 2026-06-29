"""
Registers the MongoDB Kafka source connector using MONGO_URI from .env.
Run this once after `docker compose up -d --build`.

Usage:
    python register_connector.py
    python register_connector.py --delete   # delete then re-register
"""
import argparse
import json
import os
import sys
sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import requests
from dotenv import load_dotenv

from etl.config import MONGO_URI

CONNECT_URL = "http://localhost:8083/connectors"
CONNECTOR_NAME = "mongo-sales-source"


def load_config() -> dict:
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "connector_config.json")) as f:
        config = json.load(f)
    # Connector URI must not include the database path — strip /sales_db if present
    uri = MONGO_URI.split("/sales_db")[0].split("?")[0]
    uri += "/?retryWrites=true&w=majority"
    config["config"]["connection.uri"] = uri
    return config


def delete_connector() -> None:
    r = requests.delete(f"{CONNECT_URL}/{CONNECTOR_NAME}")
    if r.status_code in (200, 204):
        print(f"[CONNECTOR] Deleted {CONNECTOR_NAME}")
    elif r.status_code == 404:
        print(f"[CONNECTOR] {CONNECTOR_NAME} not found — nothing to delete")
    else:
        print(f"[CONNECTOR] Delete failed: {r.status_code} {r.text}")


def register_connector() -> None:
    config = load_config()
    r = requests.post(CONNECT_URL, json=config, headers={"Content-Type": "application/json"})
    if r.status_code in (200, 201):
        print(f"[CONNECTOR] Registered {CONNECTOR_NAME} successfully")
    elif r.status_code == 409:
        print(f"[CONNECTOR] Already exists — use --delete to re-register")
    else:
        print(f"[CONNECTOR] Registration failed: {r.status_code} {r.text}")
        sys.exit(1)


def check_status() -> None:
    r = requests.get(f"{CONNECT_URL}/{CONNECTOR_NAME}/status")
    if r.status_code == 200:
        state = r.json()["connector"]["state"]
        task_state = r.json()["tasks"][0]["state"] if r.json()["tasks"] else "NO TASKS"
        print(f"[CONNECTOR] Status: connector={state}, task={task_state}")
    else:
        print(f"[CONNECTOR] Could not get status: {r.status_code}")


if __name__ == "__main__":
    load_dotenv()
    parser = argparse.ArgumentParser()
    parser.add_argument("--delete", action="store_true", help="Delete before re-registering")
    args = parser.parse_args()

    if args.delete:
        delete_connector()

    register_connector()
    check_status()
