"""
Pipeline Dashboard API

Start:
    uvicorn api.dashboard_api:app --reload --port 8001

Pages (hash-routed SPA):
    #home      Pipeline architecture + live Kafka event feed
    #data      MongoDB CRUD (insert / update / delete)
    #pipeline  Run ELT pipeline with streaming output
    #admin     Semantic search + system stats + Metabase sync
"""
import asyncio
import json
import os
import queue
import subprocess
import sys
import threading
from contextlib import asynccontextmanager
from typing import Optional

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import psycopg2
import pymongo
from bson import ObjectId
from fastapi import FastAPI, Query, HTTPException, Body
from fastapi.responses import HTMLResponse, StreamingResponse
from pgvector.psycopg2 import register_vector
from sentence_transformers import SentenceTransformer

from etl.config import (
    DB_CONFIG, EMBEDDING_MODEL, MONGO_URI, MONGO_DB, COLLECTIONS,
    PG_SCHEMA_SILVER, PG_SCHEMA_GOLD, PG_SCHEMA_CDC,
)

_model: Optional[SentenceTransformer] = None
_pg_conn: Optional[psycopg2.extensions.connection] = None
_mongo_client: Optional[pymongo.MongoClient] = None
_BASE = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _model, _mongo_client
    print(f"Loading embedding model: {EMBEDDING_MODEL} ...")
    _model = SentenceTransformer(EMBEDDING_MODEL)
    _mongo_client = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
    _get_pg()
    print("Dashboard API ready.")
    yield
    if _pg_conn and not _pg_conn.closed:
        _pg_conn.close()
    if _mongo_client:
        _mongo_client.close()


app = FastAPI(title="Pipeline Dashboard", lifespan=lifespan)


# ── helpers ────────────────────────────────────────────────────────────────

def _get_pg():
    global _pg_conn
    if _pg_conn is None or _pg_conn.closed:
        c = DB_CONFIG
        _pg_conn = psycopg2.connect(
            host=c["host"], port=c["port"],
            dbname=c["dbname"], user=c["user"], password=c["password"],
        )
        _pg_conn.autocommit = True
        register_vector(_pg_conn)
    return _pg_conn


def _mongo_db():
    return _mongo_client[MONGO_DB]


def _to_json(doc) -> dict:
    if doc is None:
        return {}
    out = {}
    for k, v in doc.items():
        if isinstance(v, ObjectId):
            out[k] = str(v)
        elif isinstance(v, dict):
            out[k] = _to_json(v)
        elif isinstance(v, list):
            out[k] = [
                _to_json(i) if isinstance(i, dict)
                else (str(i) if isinstance(i, ObjectId) else i)
                for i in v
            ]
        else:
            out[k] = v
    return out


def _encode(q: str):
    return _model.encode(q).tolist()


def _match_score(q: str, primary: str, secondary: str = "") -> float:
    ql = q.lower().strip()
    p  = primary.lower().strip()
    s  = secondary.lower().strip()
    if not ql:
        return 1.0
    if p == ql or f"{p} {s}".strip() == ql:
        return 1.0
    if p.startswith(ql):
        return round(min(0.5 + 0.5 * len(ql) / max(len(p), 1), 0.99), 2)
    if s.startswith(ql):
        return round(min(0.4 + 0.4 * len(ql) / max(len(s), 1), 0.80), 2)
    if ql in p or ql in s:
        return 0.55
    return 0.35


def _vec_search(table: str, cols: str, limit: int, emb) -> list:
    conn = _get_pg()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""SELECT {cols},
                           round((1-(embedding<=>%s::vector))::numeric,4) AS similarity
                    FROM {PG_SCHEMA_SILVER}.{table}
                    ORDER BY embedding<=>%s::vector LIMIT %s""",
                (emb, emb, limit),
            )
            c = [d[0] for d in cur.description]
            return [dict(zip(c, r)) for r in cur.fetchall()]
    except Exception as e:
        conn.rollback()
        raise HTTPException(500, str(e))


# ── stats ──────────────────────────────────────────────────────────────────

@app.get("/api/stats")
def api_stats():
    conn = _get_pg()
    out = {}
    checks = [
        (PG_SCHEMA_SILVER, "customers"), (PG_SCHEMA_SILVER, "products"),
        (PG_SCHEMA_SILVER, "orders"),    (PG_SCHEMA_SILVER, "order_items"),
        (PG_SCHEMA_SILVER, "payments"),
        (PG_SCHEMA_GOLD,   "customer_metrics"),
        (PG_SCHEMA_GOLD,   "product_metrics"),
        (PG_SCHEMA_GOLD,   "monthly_sales"),
        (PG_SCHEMA_CDC,    "kafka_events"),
    ]
    for schema, tbl in checks:
        try:
            with conn.cursor() as cur:
                cur.execute(f"SELECT COUNT(*) FROM {schema}.{tbl}")
                out[f"{schema}.{tbl}"] = cur.fetchone()[0]
        except Exception:
            out[f"{schema}.{tbl}"] = None
            conn.rollback()
    return out


@app.get("/api/health")
def api_health():
    status: dict = {"api": "ok"}
    try:
        with _get_pg().cursor() as cur:
            cur.execute("SELECT 1")
        status["postgres"] = "ok"
    except Exception as e:
        status["postgres"] = str(e)
    try:
        _mongo_db().command("ping")
        status["mongodb"] = "ok"
    except Exception as e:
        status["mongodb"] = str(e)
    return status


# ── kafka events ───────────────────────────────────────────────────────────

@app.get("/api/kafka/events")
def api_kafka_events(limit: int = Query(50, le=200)):
    conn = _get_pg()
    try:
        with conn.cursor() as cur:
            cur.execute(
                f"""SELECT event_id, operation_type, collection, event_ts,
                           updated_fields, document_key
                    FROM {PG_SCHEMA_CDC}.kafka_events
                    ORDER BY cluster_time DESC LIMIT %s""",
                (limit,),
            )
            cols = [d[0] for d in cur.description]
            return [dict(zip(cols, r)) for r in cur.fetchall()]
    except Exception as e:
        conn.rollback()
        raise HTTPException(500, str(e))


# ── MongoDB CRUD ───────────────────────────────────────────────────────────

@app.get("/api/mongo/{collection}")
def mongo_list(collection: str, limit: int = Query(25, le=100)):
    if collection not in COLLECTIONS:
        raise HTTPException(400, f"Unknown collection: {collection}")
    docs = list(_mongo_db()[collection].find({}).sort("_id", -1).limit(limit))
    return [_to_json(d) for d in docs]


@app.post("/api/mongo/{collection}")
def mongo_insert(collection: str, payload: dict = Body(...)):
    if collection not in COLLECTIONS:
        raise HTTPException(400, f"Unknown collection: {collection}")
    payload.pop("_id", None)
    result = _mongo_db()[collection].insert_one(payload)
    return {"inserted_id": str(result.inserted_id), "ok": True}


@app.put("/api/mongo/{collection}/{doc_id}")
def mongo_update(collection: str, doc_id: str, payload: dict = Body(...)):
    if collection not in COLLECTIONS:
        raise HTTPException(400, f"Unknown collection: {collection}")
    payload.pop("_id", None)
    r = _mongo_db()[collection].update_one(
        {"_id": ObjectId(doc_id)}, {"$set": payload}
    )
    return {"matched": r.matched_count, "modified": r.modified_count}


@app.delete("/api/mongo/{collection}/{doc_id}")
def mongo_delete(collection: str, doc_id: str):
    if collection not in COLLECTIONS:
        raise HTTPException(400, f"Unknown collection: {collection}")
    r = _mongo_db()[collection].delete_one({"_id": ObjectId(doc_id)})
    return {"deleted": r.deleted_count}


# ── pipeline SSE ───────────────────────────────────────────────────────────

@app.get("/api/pipeline/run")
async def pipeline_run(
    mode: str = Query("batch"),
    timeout: int = Query(60),
    auto_transform: int = Query(0),
):
    cmd = [sys.executable, os.path.join(_BASE, "main.py")]
    if mode == "streaming":
        cmd += ["--streaming"]
        if auto_transform > 0:
            cmd += ["--auto-transform", str(auto_transform)]
    elif mode == "transform":
        cmd += ["--transform-only"]
    else:
        cmd += ["--timeout", str(timeout)]

    async def stream():
        yield f"data: {json.dumps('Starting: ' + ' '.join(os.path.basename(c) for c in cmd))}\n\n"

        # Use a thread + queue so asyncio.create_subprocess_exec (broken on
        # Windows SelectorEventLoop) is never needed.
        q: queue.Queue = queue.Queue()

        def _run():
            try:
                proc = subprocess.Popen(
                    cmd, cwd=_BASE,
                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                )
                for raw in proc.stdout:
                    q.put(raw.decode("utf-8", errors="replace").rstrip())
                proc.wait()
                q.put(f"[EXIT] code={proc.returncode}")
            except Exception as exc:
                q.put(f"[ERROR] {type(exc).__name__}: {exc!r}")
            finally:
                q.put(None)  # sentinel

        threading.Thread(target=_run, daemon=True).start()

        loop = asyncio.get_event_loop()
        while True:
            text = await loop.run_in_executor(None, q.get)
            if text is None:
                break
            if text:
                yield f"data: {json.dumps(text)}\n\n"

        yield "data: __DONE__\n\n"

    return StreamingResponse(
        stream(), media_type="text/event-stream",
        headers={"Cache-Control": "no-cache", "X-Accel-Buffering": "no"},
    )


# ── semantic search ────────────────────────────────────────────────────────

@app.get("/api/search/products")
def search_products(q: str = Query(...), limit: int = Query(10, ge=1, le=50)):
    if not q.strip():
        raise HTTPException(400, "Query cannot be empty")
    return {"query": q, "results": _vec_search(
        "products_vectors", "product_id, product_name, category, price", limit, _encode(q),
    )}


@app.get("/api/search/customers")
def search_customers(q: str = Query(...), limit: int = Query(10, ge=1, le=50)):
    if not q.strip():
        raise HTTPException(400, "Query cannot be empty")
    return {"query": q, "results": _vec_search(
        "customers_vectors", "customer_id, full_name, email, city", limit, _encode(q),
    )}


@app.get("/api/autocomplete/products")
def ac_products(q: str = Query(""), limit: int = Query(8, le=20)):
    if len(q.strip()) < 1:
        return []
    conn = _get_pg()
    with conn.cursor() as cur:
        cur.execute(
            f"SELECT product_id, product_name, category, price FROM {PG_SCHEMA_SILVER}.products"
            " WHERE product_name ILIKE %s"
            " ORDER BY CASE WHEN product_name ILIKE %s THEN 0 ELSE 1 END, product_name LIMIT %s",
            (f"%{q}%", f"{q}%", limit),
        )
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        for row in rows:
            row["score"] = _match_score(q, row.get("product_name", ""))
        return rows


@app.get("/api/autocomplete/customers")
def ac_customers(q: str = Query(""), limit: int = Query(8, le=20)):
    if len(q.strip()) < 1:
        return []
    conn = _get_pg()
    with conn.cursor() as cur:
        cur.execute(
            f"""SELECT customer_id, first_name||' '||last_name AS full_name, email, city
                FROM {PG_SCHEMA_SILVER}.customers
                WHERE first_name ILIKE %s OR last_name ILIKE %s OR email ILIKE %s OR city ILIKE %s
                ORDER BY
                    CASE WHEN first_name ILIKE %s THEN 0
                         WHEN last_name  ILIKE %s THEN 1
                         ELSE 2 END,
                    last_name
                LIMIT %s""",
            (f"%{q}%",) * 4 + (f"{q}%", f"{q}%", limit),
        )
        cols = [d[0] for d in cur.description]
        rows = [dict(zip(cols, r)) for r in cur.fetchall()]
        for row in rows:
            first, _, last = row.get("full_name", "").partition(" ")
            row["score"] = _match_score(q, first, last)
        return rows


# ── Metabase sync ──────────────────────────────────────────────────────────

@app.post("/api/metabase/sync")
async def metabase_sync():
    import urllib.request
    mb_url  = os.getenv("METABASE_URL",      "http://localhost:3000")
    mb_user = os.getenv("METABASE_USER",     "")
    mb_pass = os.getenv("METABASE_PASSWORD", "")
    mb_db   = os.getenv("METABASE_DB_ID",    "2")

    def _post(url, body=None, extra_headers=None):
        data = json.dumps(body).encode() if body else b""
        req = urllib.request.Request(url, data=data, method="POST")
        req.add_header("Content-Type", "application/json")
        for k, v in (extra_headers or {}).items():
            req.add_header(k, v)
        with urllib.request.urlopen(req, timeout=10) as r:
            return json.loads(r.read())

    try:
        session = _post(f"{mb_url}/api/session", {"username": mb_user, "password": mb_pass})
        h = {"X-Metabase-Session": session["id"]}
        _post(f"{mb_url}/api/database/{mb_db}/sync_schema",   extra_headers=h)
        _post(f"{mb_url}/api/database/{mb_db}/rescan_values", extra_headers=h)
        return {"status": "sync triggered", "database_id": mb_db}
    except Exception as e:
        raise HTTPException(500, f"Metabase sync failed: {e}")


# ── SPA ────────────────────────────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse)
def root():
    return HTMLResponse(_HTML)


_HTML = """<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1.0">
<title>Mongo-Kafka Pipeline Dashboard</title>
<style>
*,*::before,*::after{box-sizing:border-box;margin:0;padding:0}
body{font-family:system-ui,sans-serif;background:#0f0f1a;color:#e2e8f0;display:flex;height:100vh;overflow:hidden}

/* sidebar */
nav{width:220px;min-width:220px;background:#1a1a2e;display:flex;flex-direction:column;border-right:1px solid #2d2d4a}
.logo{padding:20px 20px 18px;border-bottom:1px solid #2d2d4a}
.logo h1{font-size:.95rem;font-weight:700;color:#4f8ef7;letter-spacing:.06em}
.logo p{font-size:.7rem;color:#64748b;margin-top:3px}
.nav-link{display:flex;align-items:center;gap:10px;padding:12px 20px;cursor:pointer;color:#94a3b8;font-size:.85rem;font-weight:500;transition:all .15s;border-left:3px solid transparent}
.nav-link:hover{background:#252542;color:#e2e8f0}
.nav-link.active{background:#252542;color:#4f8ef7;border-left-color:#4f8ef7}
.nav-bottom{margin-top:auto;padding:16px 20px;border-top:1px solid #2d2d4a}
.health-dot{display:inline-block;width:8px;height:8px;border-radius:50%;margin-right:6px}
.health-ok{background:#22c55e} .health-err{background:#ef4444} .health-unk{background:#f59e0b}

/* main */
main{flex:1;overflow-y:auto;padding:28px 32px}
.page{display:none}
.page.active{display:block}
h2{font-size:1.35rem;font-weight:700;margin-bottom:22px;color:#f1f5f9}
h3{font-size:.95rem;font-weight:600;color:#cbd5e1}

/* cards */
.card{background:#1e1e30;border:1px solid #2d2d4a;border-radius:10px;padding:16px 20px}
.grid-4{display:grid;grid-template-columns:repeat(4,1fr);gap:10px;margin-bottom:26px}
.grid-3{display:grid;grid-template-columns:repeat(3,1fr);gap:12px;margin-bottom:26px}
.stat-card{background:#1e1e30;border:1px solid #2d2d4a;border-radius:10px;padding:14px 16px}
.stat-card .sv{font-size:1.7rem;font-weight:700;color:#4f8ef7}
.stat-card .sl{font-size:.73rem;color:#94a3b8;margin-top:3px}
.stat-card .ss{font-size:.62rem;color:#4f8ef7;opacity:.6;margin-top:2px}

/* pipeline flow */
.flow{display:flex;align-items:center;overflow-x:auto;padding:18px 0 24px;gap:0;scrollbar-width:thin}
.flow-box{flex-shrink:0;background:#1e1e30;border:1px solid #3d3d5c;border-radius:8px;padding:12px 10px;text-align:center;min-width:82px;position:relative;transition:border-color .3s}
.flow-box.active-stage{border-color:#4f8ef7;box-shadow:0 0 12px rgba(79,142,247,.3)}
.flow-icon{font-size:1.35rem}
.flow-lbl{font-size:.62rem;color:#94a3b8;margin-top:4px;line-height:1.3}
.flow-dot{width:7px;height:7px;border-radius:50%;background:#22c55e;position:absolute;top:6px;right:6px}
@keyframes dotpulse{0%{box-shadow:0 0 0 0 rgba(79,142,247,.8)}70%{box-shadow:0 0 0 8px rgba(79,142,247,0)}100%{box-shadow:0 0 0 0 rgba(79,142,247,0)}}
.flow-dot.pulse{animation:dotpulse .8s ease-out}
.flow-arrow{flex-shrink:0;color:#4f8ef7;padding:0 5px;font-size:.9rem;opacity:.7}

/* events table */
.tbl-wrap{background:#1e1e30;border:1px solid #2d2d4a;border-radius:10px;overflow:hidden;margin-bottom:22px}
table{width:100%;border-collapse:collapse;font-size:.78rem}
th{background:#252542;padding:9px 14px;text-align:left;color:#64748b;font-weight:600;font-size:.68rem;text-transform:uppercase;letter-spacing:.05em}
td{padding:9px 14px;border-top:1px solid #2d2d4a;color:#cbd5e1}
tr:hover td{background:#252542}
.op{display:inline-block;padding:2px 8px;border-radius:10px;font-size:.66rem;font-weight:700}
.op-insert{background:#14532d;color:#86efac} .op-update{background:#1e3a5f;color:#93c5fd}
.op-delete{background:#450a0a;color:#fca5a5} .op-replace{background:#3b1a6e;color:#d8b4fe}

/* tabs */
.tabs{display:flex;gap:3px;background:#1e1e30;padding:4px;border-radius:8px;border:1px solid #2d2d4a;width:fit-content;margin-bottom:14px}
.tab{padding:6px 14px;border-radius:5px;cursor:pointer;font-size:.8rem;font-weight:500;color:#64748b;transition:all .15s;user-select:none}
.tab.active{background:#4f8ef7;color:#fff}

/* buttons */
.btn{padding:8px 16px;border-radius:7px;border:none;cursor:pointer;font-size:.82rem;font-weight:600;transition:all .15s;text-decoration:none;display:inline-block}
.btn-primary{background:#4f8ef7;color:#fff} .btn-primary:hover{background:#3b7dd8}
.btn-danger{background:#ef4444;color:#fff}  .btn-danger:hover{background:#dc2626}
.btn-success{background:#22c55e;color:#fff} .btn-success:hover{background:#16a34a}
.btn-ghost{background:transparent;color:#94a3b8;border:1px solid #3d3d5c} .btn-ghost:hover{background:#252542;color:#e2e8f0}
.btn-sm{padding:5px 10px;font-size:.74rem}
.btn:disabled{opacity:.45;cursor:not-allowed}
.action-bar{display:flex;justify-content:space-between;align-items:center;margin-bottom:12px}
.badge-info{background:#1e3a5f;color:#93c5fd;font-size:.7rem;padding:3px 10px;border-radius:10px;font-weight:600}

/* data table */
.data-tbl-wrap{background:#1e1e30;border:1px solid #2d2d4a;border-radius:10px;overflow:auto;max-height:calc(100vh - 300px)}
.data-tbl-wrap td{max-width:180px;overflow:hidden;text-overflow:ellipsis;white-space:nowrap}
.data-tbl-wrap td.act{white-space:nowrap;min-width:100px}

/* modal */
.overlay{display:none;position:fixed;inset:0;background:rgba(0,0,0,.72);z-index:1000;align-items:center;justify-content:center}
.overlay.open{display:flex}
.modal{background:#1e1e30;border:1px solid #3d3d5c;border-radius:12px;padding:24px;width:460px;max-height:82vh;overflow-y:auto}
.modal h3{margin-bottom:16px;font-size:1.05rem;color:#f1f5f9}
.field{margin-bottom:13px}
.field label{display:block;font-size:.76rem;color:#94a3b8;margin-bottom:5px;font-weight:500}
.field input,.field select{width:100%;padding:8px 12px;background:#252542;border:1px solid #3d3d5c;border-radius:6px;color:#e2e8f0;font-size:.85rem;outline:none}
.field input:focus,.field select:focus{border-color:#4f8ef7}
.modal-actions{display:flex;gap:8px;justify-content:flex-end;margin-top:18px}

/* pipeline runner */
.mode-cards{display:grid;grid-template-columns:repeat(3,1fr);gap:10px;margin-bottom:18px}
.mode-card{background:#1e1e30;border:2px solid #2d2d4a;border-radius:10px;padding:14px;cursor:pointer;transition:all .15s}
.mode-card:hover{border-color:#4f8ef7}
.mode-card.selected{border-color:#4f8ef7;background:#1a2a4a}
.mode-card h4{font-size:.9rem;margin-bottom:3px;color:#f1f5f9}
.mode-card p{font-size:.72rem;color:#64748b;line-height:1.4}
.cfg-row{display:flex;gap:12px;align-items:flex-end;margin-bottom:16px}
.cfg-row .field{margin:0;flex:1}
.log-con{background:#0a0a14;border:1px solid #2d2d4a;border-radius:8px;padding:12px 14px;height:340px;overflow-y:auto;font-family:'Cascadia Code','Fira Code',monospace;font-size:.76rem;color:#a3e635;line-height:1.65}
.log-line.err{color:#fca5a5} .log-line.info{color:#93c5fd} .log-line.done{color:#86efac;font-weight:600}
.run-wrap{text-align:center;margin:16px 0}
.run-btn{padding:13px 48px;font-size:.95rem;border-radius:10px;background:#22c55e;color:#fff;border:none;cursor:pointer;font-weight:700;transition:all .15s}
.run-btn:hover{background:#16a34a} .run-btn.running{background:#ef4444} .run-btn:hover.running{background:#dc2626}

/* search */
.srch-wrap{position:relative;margin-bottom:18px}
.srch-wrap input{width:100%;padding:11px 100px 11px 16px;background:#252542;border:1px solid #3d3d5c;border-radius:8px;color:#e2e8f0;font-size:.92rem;outline:none}
.srch-wrap input:focus{border-color:#4f8ef7}
.srch-btn{position:absolute;right:8px;top:50%;transform:translateY(-50%);background:#4f8ef7;color:#fff;border:none;border-radius:6px;padding:7px 14px;font-size:.8rem;font-weight:600;cursor:pointer}
.dropdown{position:absolute;top:calc(100% + 4px);left:0;right:0;background:#1e1e30;border:1px solid #3d3d5c;border-radius:8px;box-shadow:0 8px 24px rgba(0,0,0,.35);z-index:100;overflow:hidden;display:none}
.dropdown.open{display:block}
.sug-item{padding:9px 16px;cursor:pointer;display:flex;justify-content:space-between;font-size:.8rem;border-bottom:1px solid #2d2d4a;color:#e2e8f0}
.sug-item:last-child{border-bottom:none} .sug-item:hover{background:#252542}
.res-card{background:#1e1e30;border:1px solid #2d2d4a;border-radius:8px;padding:12px 16px;margin-bottom:8px;display:flex;justify-content:space-between;align-items:center}
.res-name{font-weight:600;color:#f1f5f9;margin-bottom:2px} .res-meta{font-size:.76rem;color:#64748b}
.res-right{width:80px;text-align:right;flex-shrink:0}
.res-sim{font-size:.95rem;font-weight:700;color:#4f8ef7}
.res-bar{height:4px;border-radius:2px;background:linear-gradient(90deg,#4f8ef7,#22c55e);margin-top:5px}

/* toast */
.toast-wrap{position:fixed;bottom:20px;right:20px;z-index:9999;display:flex;flex-direction:column;gap:8px}
.toast{padding:11px 16px;border-radius:8px;font-size:.82rem;font-weight:500;max-width:320px;animation:tin .25s ease}
@keyframes tin{from{transform:translateX(100%);opacity:0}to{transform:translateX(0);opacity:1}}
.toast.success{background:#14532d;color:#86efac;border:1px solid #22c55e}
.toast.error{background:#450a0a;color:#fca5a5;border:1px solid #ef4444}
.toast.info{background:#1e3a5f;color:#93c5fd;border:1px solid #4f8ef7}

/* misc */
.empty{color:#64748b;font-size:.82rem;padding:20px;text-align:center}
.sec-head{display:flex;justify-content:space-between;align-items:center;margin-bottom:12px}
.ref-btn{font-size:.76rem;color:#4f8ef7;cursor:pointer;background:none;border:none;padding:0}
.sep{height:1px;background:#2d2d4a;margin:24px 0}
</style>
</head>
<body>

<!-- ── Sidebar ── -->
<nav>
  <div class="logo">
    <h1>MONGO-KAFKA</h1>
    <p>ELT Pipeline V2 Dashboard</p>
  </div>
  <div class="nav-link active" id="nav-home" onclick="nav('home')">Home</div>
  <div class="nav-link" id="nav-data" onclick="nav('data')">Data Manager</div>
  <div class="nav-link" id="nav-pipeline" onclick="nav('pipeline')">Pipeline Runner</div>
  <div class="nav-link" id="nav-admin" onclick="nav('admin')">Admin &amp; Search</div>
  <div class="nav-bottom">
    <div style="font-size:.68rem;color:#64748b;margin-bottom:6px;text-transform:uppercase;letter-spacing:.06em">Services</div>
    <div style="font-size:.75rem;color:#94a3b8;line-height:1.8">
      <span class="health-dot health-unk" id="hd-pg"></span>PostgreSQL<br>
      <span class="health-dot health-unk" id="hd-mg"></span>MongoDB
    </div>
  </div>
</nav>

<!-- ── Main ── -->
<main>

<!-- ═══════════ HOME ═══════════ -->
<section class="page active" id="page-home">
  <h2>Pipeline Architecture</h2>

  <div class="flow" id="flow">
    <div class="flow-box" id="fb-mongo"><div class="flow-dot" id="fd-mongo"></div><div class="flow-icon">🍃</div><div class="flow-lbl">MongoDB<br>Atlas</div></div>
    <div class="flow-arrow">→</div>
    <div class="flow-box" id="fb-connector"><div class="flow-dot" id="fd-connector"></div><div class="flow-icon">🔌</div><div class="flow-lbl">Kafka<br>Connect</div></div>
    <div class="flow-arrow">→</div>
    <div class="flow-box" id="fb-kafka"><div class="flow-dot" id="fd-kafka"></div><div class="flow-icon">⚡</div><div class="flow-lbl">Kafka<br>Topics (5)</div></div>
    <div class="flow-arrow">→</div>
    <div class="flow-box" id="fb-consumer"><div class="flow-dot" id="fd-consumer"></div><div class="flow-icon">📥</div><div class="flow-lbl">Consumer</div></div>
    <div class="flow-arrow">→</div>
    <div class="flow-box" id="fb-bronze"><div class="flow-dot" id="fd-bronze"></div><div class="flow-icon">🥉</div><div class="flow-lbl">Bronze<br>Parquet</div></div>
    <div class="flow-arrow">→</div>
    <div class="flow-box" id="fb-transform"><div class="flow-dot" id="fd-transform"></div><div class="flow-icon">⚙️</div><div class="flow-lbl">Transform</div></div>
    <div class="flow-arrow">→</div>
    <div class="flow-box" id="fb-silver"><div class="flow-dot" id="fd-silver"></div><div class="flow-icon">🥈</div><div class="flow-lbl">Silver /<br>Gold</div></div>
    <div class="flow-arrow">→</div>
    <div class="flow-box" id="fb-pg"><div class="flow-dot" id="fd-pg"></div><div class="flow-icon">🐘</div><div class="flow-lbl">PostgreSQL<br>+pgvector</div></div>
    <div class="flow-arrow">→</div>
    <div class="flow-box" id="fb-metabase"><div class="flow-dot" id="fd-metabase"></div><div class="flow-icon">📊</div><div class="flow-lbl">Metabase</div></div>
  </div>

  <div class="sec-head">
    <h3>Table Row Counts</h3>
    <button class="ref-btn" onclick="loadStats()">↻ Refresh</button>
  </div>
  <div class="grid-4">
    <div class="stat-card"><div class="sv" id="st-customers">—</div><div class="sl">Customers</div><div class="ss">silver</div></div>
    <div class="stat-card"><div class="sv" id="st-products">—</div><div class="sl">Products</div><div class="ss">silver</div></div>
    <div class="stat-card"><div class="sv" id="st-orders">—</div><div class="sl">Orders</div><div class="ss">silver</div></div>
    <div class="stat-card"><div class="sv" id="st-payments">—</div><div class="sl">Payments</div><div class="ss">silver</div></div>
    <div class="stat-card"><div class="sv" id="st-cm">—</div><div class="sl">Customer Metrics</div><div class="ss">gold</div></div>
    <div class="stat-card"><div class="sv" id="st-pm">—</div><div class="sl">Product Metrics</div><div class="ss">gold</div></div>
    <div class="stat-card"><div class="sv" id="st-ms">—</div><div class="sl">Monthly Sales</div><div class="ss">gold</div></div>
    <div class="stat-card"><div class="sv" id="st-ke" style="color:#22c55e">—</div><div class="sl">Kafka Events (CDC)</div><div class="ss">cdc</div></div>
  </div>

  <div class="sec-head">
    <h3>Recent Kafka Events <span id="evt-badge" style="font-size:.7rem;font-weight:400;color:#64748b;margin-left:6px">(auto-refresh 8s)</span></h3>
    <button class="ref-btn" onclick="loadEvents()">↻ Refresh</button>
  </div>
  <div class="tbl-wrap">
    <table>
      <thead><tr><th>Time</th><th>Operation</th><th>Collection</th><th>Document Key</th><th>Changed Fields</th></tr></thead>
      <tbody id="evt-tbody"><tr><td colspan="5" class="empty">Loading…</td></tr></tbody>
    </table>
  </div>
</section>

<!-- ═══════════ DATA MANAGER ═══════════ -->
<section class="page" id="page-data">
  <h2>MongoDB Data Manager</h2>
  <div class="tabs" id="col-tabs">
    <div class="tab active" onclick="switchCol('customers')">Customers</div>
    <div class="tab" onclick="switchCol('products')">Products</div>
    <div class="tab" onclick="switchCol('orders')">Orders</div>
    <div class="tab" onclick="switchCol('order_items')">Order Items</div>
    <div class="tab" onclick="switchCol('payments')">Payments</div>
  </div>
  <div class="action-bar">
    <span class="badge-info" id="col-count">0 docs</span>
    <div style="display:flex;gap:8px">
      <button class="btn btn-ghost btn-sm" onclick="loadCollection()">↻ Refresh</button>
      <button class="btn btn-primary btn-sm" onclick="showModal('insert')">+ Insert</button>
    </div>
  </div>
  <div class="data-tbl-wrap">
    <table>
      <thead><tr id="col-thead"></tr></thead>
      <tbody id="col-tbody"><tr><td class="empty">Loading…</td></tr></tbody>
    </table>
  </div>
  <p style="font-size:.72rem;color:#64748b;margin-top:10px">
    Writes go directly to MongoDB Atlas → change stream → Kafka Connect picks them up automatically.
    Run the pipeline to propagate to Silver / Gold / pgvector.
  </p>
</section>

<!-- ═══════════ PIPELINE RUNNER ═══════════ -->
<section class="page" id="page-pipeline">
  <h2>Pipeline Runner</h2>
  <div class="mode-cards">
    <div class="mode-card selected" id="mc-batch" onclick="selectMode('batch')">
      <h4>Batch</h4>
      <p>Consume Kafka for N seconds, then transform + load all layers</p>
    </div>
    <div class="mode-card" id="mc-transform" onclick="selectMode('transform')">
      <h4>Transform Only</h4>
      <p>Skip consume — re-run transform + load from existing Bronze files</p>
    </div>
    <div class="mode-card" id="mc-streaming" onclick="selectMode('streaming')">
      <h4>∞ Streaming</h4>
      <p>Continuous consumer with optional auto-transform interval</p>
    </div>
  </div>
  <div class="cfg-row">
    <div class="field">
      <label>Batch timeout (seconds)</label>
      <input type="number" id="cfg-timeout" value="60" min="10" max="600" style="width:120px">
    </div>
    <div class="field">
      <label>Auto-transform interval — streaming only (0 = off)</label>
      <input type="number" id="cfg-auto" value="0" min="0" max="3600" style="width:120px" disabled>
    </div>
  </div>
  <div class="run-wrap">
    <button class="run-btn" id="run-btn" onclick="togglePipeline()">▶ Run Pipeline</button>
  </div>
  <div class="sec-head">
    <h3>Output Log</h3>
    <button class="btn btn-ghost btn-sm" onclick="clearLog()">Clear</button>
  </div>
  <div class="log-con" id="log-con">
    <div class="log-line" style="color:#4f8ef7">Ready. Select a mode and click Run Pipeline.</div>
  </div>
</section>

<!-- ═══════════ ADMIN ═══════════ -->
<section class="page" id="page-admin">
  <h2>Admin Panel</h2>

  <div class="sec-head" style="margin-bottom:14px">
    <h3>System Stats</h3>
    <div style="display:flex;gap:8px">
      <button class="btn btn-ghost btn-sm" onclick="loadStats()">↻ Refresh</button>
      <button class="btn btn-primary btn-sm" onclick="syncMetabase()">⟳ Sync Metabase</button>
      <a href="http://localhost:3000" target="_blank" class="btn btn-ghost btn-sm">Open Metabase ↗</a>
    </div>
  </div>
  <div class="grid-3">
    <div class="card">
      <div style="font-size:.62rem;color:#4f8ef7;letter-spacing:.06em;margin-bottom:10px">SILVER SCHEMA</div>
      <div id="adm-silver"></div>
    </div>
    <div class="card">
      <div style="font-size:.62rem;color:#f59e0b;letter-spacing:.06em;margin-bottom:10px">GOLD SCHEMA</div>
      <div id="adm-gold"></div>
    </div>
    <div class="card">
      <div style="font-size:.62rem;color:#22c55e;letter-spacing:.06em;margin-bottom:10px">CDC SCHEMA</div>
      <div id="adm-cdc"></div>
    </div>
  </div>

  <div class="sep"></div>
  <h3 style="margin-bottom:14px">Semantic Search &nbsp;<span style="font-size:.7rem;color:#64748b;font-weight:400">pgvector · all-MiniLM-L6-v2</span></h3>
  <div class="tabs" id="srch-tabs">
    <div class="tab active" onclick="switchSearch('products')">Products</div>
    <div class="tab" onclick="switchSearch('customers')">Customers</div>
  </div>
  <div class="srch-wrap">
    <input id="srch-input" type="text" placeholder="e.g. wireless headphones, laptop…" autocomplete="off">
    <button class="srch-btn" onclick="runSearch()">Search</button>
    <div class="dropdown" id="srch-dd"></div>
  </div>
  <div id="srch-results"></div>
</section>

</main>

<!-- ── CRUD Modal ── -->
<div class="overlay" id="modal-overlay" onclick="closeOverlay(event)">
  <div class="modal" onclick="event.stopPropagation()">
    <h3 id="modal-title">Insert Document</h3>
    <form id="modal-form" onsubmit="submitForm(event)">
      <div id="modal-fields"></div>
      <div class="modal-actions">
        <button type="button" class="btn btn-ghost btn-sm" onclick="closeModal()">Cancel</button>
        <button type="submit" class="btn btn-primary btn-sm" id="modal-submit">Save</button>
      </div>
    </form>
  </div>
</div>

<!-- ── Toast ── -->
<div class="toast-wrap" id="toast-wrap"></div>

<script>
// ── state ──────────────────────────────────────────────────────────────────
let curPage = 'home', curCol = 'customers', curSearch = 'products';
let pMode = 'batch', pRunning = false, pESS = null;
let modalMode = 'insert', editId = null, colDocs = [];
let debTimer = null, sugs = [], kbdI = -1, prevKE = 0;

const SCHEMAS = {
  customers: [
    {n:'first_name',l:'First Name',t:'text',r:true},
    {n:'last_name', l:'Last Name', t:'text',r:true},
    {n:'email',     l:'Email',     t:'email',r:true},
    {n:'phone',     l:'Phone',     t:'text'},
    {n:'city',      l:'City',      t:'text'},
    {n:'country',   l:'Country',   t:'text'},
    {n:'zip_code',  l:'Zip Code',  t:'text'},
  ],
  products: [
    {n:'product_name',l:'Product Name',t:'text',r:true},
    {n:'category',    l:'Category',    t:'text'},
    {n:'price',       l:'Price ($)',   t:'number',step:'0.01',min:'0'},
    {n:'stock',       l:'Stock',       t:'number',min:'0'},
  ],
  orders: [
    {n:'customer_id',  l:'Customer ID',   t:'text',r:true},
    {n:'status',       l:'Status',        t:'select',opts:['pending','processing','shipped','delivered','cancelled']},
    {n:'total_amount', l:'Total ($)',      t:'number',step:'0.01'},
    {n:'ordered_at',   l:'Ordered At',    t:'text',ph:'2024-01-15T10:30:00'},
  ],
  order_items: [
    {n:'order_id',   l:'Order ID',    t:'text',r:true},
    {n:'product_id', l:'Product ID',  t:'text',r:true},
    {n:'quantity',   l:'Quantity',    t:'number',r:true,min:'1'},
    {n:'unit_price', l:'Unit Price ($)',t:'number',step:'0.01'},
  ],
  payments: [
    {n:'order_id', l:'Order ID', t:'text',r:true},
    {n:'method',   l:'Method',   t:'select',opts:['credit_card','debit_card','paypal','bank_transfer','cash']},
    {n:'status',   l:'Status',   t:'select',opts:['pending','completed','failed','refunded']},
    {n:'amount',   l:'Amount ($)',t:'number',step:'0.01'},
    {n:'paid_at',  l:'Paid At',  t:'text',ph:'2024-01-15T10:30:00'},
  ],
};

// ── navigation ─────────────────────────────────────────────────────────────
function nav(page) {
  document.querySelectorAll('.page').forEach(p => p.classList.remove('active'));
  document.querySelectorAll('.nav-link').forEach(l => l.classList.remove('active'));
  document.getElementById('page-'+page).classList.add('active');
  document.getElementById('nav-'+page).classList.add('active');
  curPage = page;
  if (page === 'home')     { loadStats(); loadEvents(); }
  if (page === 'data')     { loadCollection(); }
  if (page === 'admin')    { loadStats(); }
}

// ── toast ──────────────────────────────────────────────────────────────────
function toast(msg, type='info') {
  const el = document.createElement('div');
  el.className = `toast ${type}`;
  el.textContent = msg;
  document.getElementById('toast-wrap').appendChild(el);
  setTimeout(() => el.remove(), 4200);
}

// ── health check ───────────────────────────────────────────────────────────
async function checkHealth() {
  try {
    const h = await fetch('/api/health').then(r => r.json());
    const set = (id, val) => {
      const el = document.getElementById(id);
      if (!el) return;
      el.className = 'health-dot ' + (val === 'ok' ? 'health-ok' : 'health-err');
    };
    set('hd-pg', h.postgres);
    set('hd-mg', h.mongodb);
  } catch(e) {}
}

// ── stats ──────────────────────────────────────────────────────────────────
async function loadStats() {
  try {
    const s = await fetch('/api/stats').then(r => r.json());
    const setEl = (id, v) => { const el = document.getElementById(id); if (el) el.textContent = v !== null && v !== undefined ? Number(v).toLocaleString() : '—'; };
    setEl('st-customers', s['silver.customers']);
    setEl('st-products',  s['silver.products']);
    setEl('st-orders',    s['silver.orders']);
    setEl('st-payments',  s['silver.payments']);
    setEl('st-cm',        s['gold.customer_metrics']);
    setEl('st-pm',        s['gold.product_metrics']);
    setEl('st-ms',        s['gold.monthly_sales']);
    setEl('st-ke',        s['cdc.kafka_events']);

    // admin detail stats
    const silver = document.getElementById('adm-silver');
    if (silver) silver.innerHTML = ['customers','products','orders','order_items','payments'].map(t =>
      `<div style="display:flex;justify-content:space-between;font-size:.8rem;padding:3px 0;border-bottom:1px solid #2d2d4a">
        <span style="color:#94a3b8">${t}</span>
        <span style="color:#4f8ef7;font-weight:600">${s['silver.'+t] !== null && s['silver.'+t] !== undefined ? Number(s['silver.'+t]).toLocaleString() : '—'}</span>
      </div>`).join('');
    const gold = document.getElementById('adm-gold');
    if (gold) gold.innerHTML = ['customer_metrics','product_metrics','monthly_sales'].map(t =>
      `<div style="display:flex;justify-content:space-between;font-size:.8rem;padding:3px 0;border-bottom:1px solid #2d2d4a">
        <span style="color:#94a3b8">${t.replace(/_/g,' ')}</span>
        <span style="color:#f59e0b;font-weight:600">${s['gold.'+t] !== null && s['gold.'+t] !== undefined ? Number(s['gold.'+t]).toLocaleString() : '—'}</span>
      </div>`).join('');
    const cdc = document.getElementById('adm-cdc');
    if (cdc) {
      const ke = s['cdc.kafka_events'];
      cdc.innerHTML = `<div style="display:flex;justify-content:space-between;font-size:.8rem;padding:3px 0">
        <span style="color:#94a3b8">kafka_events</span>
        <span style="color:#22c55e;font-weight:600">${ke !== null && ke !== undefined ? Number(ke).toLocaleString() : '—'}</span>
      </div>`;
    }
    // pulse flow dots when CDC count grows
    const ke = s['cdc.kafka_events'] || 0;
    if (ke > prevKE && prevKE > 0) ['mongo','connector','kafka','consumer','bronze'].forEach((x,i)=>setTimeout(()=>pulseDot(x),i*200));
    prevKE = ke;
  } catch(e) { console.error('Stats', e); }
}

function pulseDot(stage) {
  const d = document.getElementById('fd-'+stage);
  if (!d) return;
  d.classList.remove('pulse');
  void d.offsetWidth;
  d.classList.add('pulse');
  setTimeout(() => d.classList.remove('pulse'), 900);
}

// ── events ─────────────────────────────────────────────────────────────────
async function loadEvents() {
  try {
    const evts = await fetch('/api/kafka/events?limit=15').then(r => r.json());
    const tbody = document.getElementById('evt-tbody');
    if (!evts.length) {
      tbody.innerHTML = '<tr><td colspan="5" class="empty">No events yet — run the pipeline first.</td></tr>';
      return;
    }
    tbody.innerHTML = evts.map(e => {
      const op = e.operation_type || '';
      const cls = op === 'insert' ? 'op-insert' : op === 'update' ? 'op-update' : op === 'delete' ? 'op-delete' : 'op-replace';
      const ts = e.event_ts ? new Date(e.event_ts).toLocaleTimeString() : '—';
      let dk = '—';
      try { dk = JSON.stringify(JSON.parse(e.document_key)).slice(0,45); } catch { dk = String(e.document_key||'').slice(0,45); }
      let cf = '—';
      try { cf = e.updated_fields ? Object.keys(JSON.parse(e.updated_fields)).join(', ') : (op === 'insert' ? 'full doc' : '—'); } catch { cf = '—'; }
      return `<tr>
        <td style="color:#64748b">${ts}</td>
        <td><span class="op ${cls}">${op}</span></td>
        <td style="color:#93c5fd">${e.collection}</td>
        <td style="font-family:monospace;font-size:.72rem;color:#64748b" title="${esc(dk)}">${esc(dk)}</td>
        <td style="color:#94a3b8">${esc(cf)}</td>
      </tr>`;
    }).join('');
  } catch(e) {
    document.getElementById('evt-tbody').innerHTML = '<tr><td colspan="5" class="empty">Could not load events (pipeline not yet run?).</td></tr>';
  }
}

// ── data manager ───────────────────────────────────────────────────────────
function switchCol(col) {
  curCol = col;
  const cols = ['customers','products','orders','order_items','payments'];
  document.querySelectorAll('#col-tabs .tab').forEach((t,i) => t.classList.toggle('active', cols[i] === col));
  loadCollection();
}

async function loadCollection() {
  try {
    const docs = await fetch(`/api/mongo/${curCol}?limit=30`).then(r => r.json());
    colDocs = docs;
    document.getElementById('col-count').textContent = `${docs.length} documents`;
    if (!docs.length) {
      document.getElementById('col-thead').innerHTML = '<th>—</th>';
      document.getElementById('col-tbody').innerHTML = '<tr><td class="empty">Collection is empty — click + Insert to add a document.</td></tr>';
      return;
    }
    const fields = ['_id', ...SCHEMAS[curCol].map(f => f.n)];
    document.getElementById('col-thead').innerHTML = [...fields, 'Actions'].map(f => `<th>${f}</th>`).join('');
    document.getElementById('col-tbody').innerHTML = docs.map((doc, idx) => {
      const cells = fields.map(f => {
        const v = doc[f];
        if (v === undefined || v === null) return '<td style="color:#3d3d5c">—</td>';
        const s = typeof v === 'object' ? JSON.stringify(v) : String(v);
        return `<td title="${esc(s)}">${esc(s.length > 28 ? s.slice(0,28)+'…' : s)}</td>`;
      }).join('');
      return `<tr>${cells}<td class="act">
        <button class="btn btn-ghost btn-sm" onclick="showModal('edit',${idx})" style="margin-right:4px">Edit</button>
        <button class="btn btn-danger btn-sm" onclick="delDoc('${esc(doc._id)}')">Del</button>
      </td></tr>`;
    }).join('');
  } catch(e) { toast('Load failed: '+e.message, 'error'); }
}

function esc(s) {
  return String(s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;');
}

function showModal(mode, idx) {
  modalMode = mode;
  editId = null;
  const schema = SCHEMAS[curCol];
  document.getElementById('modal-title').textContent = (mode === 'insert' ? 'Insert' : 'Edit') + ' ' + curCol;
  document.getElementById('modal-submit').textContent = mode === 'insert' ? 'Insert' : 'Update';
  const existing = mode === 'edit' && colDocs[idx] ? colDocs[idx] : {};
  if (mode === 'edit') editId = existing._id;
  document.getElementById('modal-fields').innerHTML = schema.map(f => {
    const val = existing[f.n] !== undefined ? existing[f.n] : '';
    if (f.t === 'select') {
      const opts = f.opts.map(o => `<option value="${o}"${val===o?' selected':''}>${o}</option>`).join('');
      return `<div class="field"><label>${esc(f.l)}</label><select name="${f.n}">${opts}</select></div>`;
    }
    const ph = f.ph ? `placeholder="${f.ph}"` : '';
    return `<div class="field"><label>${esc(f.l)}${f.r?' *':''}</label>
      <input type="${f.t}" name="${f.n}" value="${esc(String(val))}" ${ph} ${f.r?'required':''} ${f.step?'step="'+f.step+'"':''} ${f.min!==undefined?'min="'+f.min+'"':''}></div>`;
  }).join('');
  document.getElementById('modal-overlay').classList.add('open');
}

function closeOverlay(e) { if (e.target === document.getElementById('modal-overlay')) closeModal(); }
function closeModal() { document.getElementById('modal-overlay').classList.remove('open'); }

async function submitForm(e) {
  e.preventDefault();
  const data = Object.fromEntries(new FormData(document.getElementById('modal-form')));
  SCHEMAS[curCol].forEach(f => { if (f.t === 'number' && data[f.n] !== '') data[f.n] = parseFloat(data[f.n]); });
  try {
    const url = modalMode === 'insert' ? `/api/mongo/${curCol}` : `/api/mongo/${curCol}/${editId}`;
    const method = modalMode === 'insert' ? 'POST' : 'PUT';
    const res = await fetch(url, {method, headers:{'Content-Type':'application/json'}, body: JSON.stringify(data)});
    const j = await res.json();
    if (!res.ok) throw new Error(j.detail || 'Error');
    closeModal();
    toast(`${modalMode === 'insert' ? 'Inserted' : 'Updated'} — Kafka change event triggered.`, 'success');
    loadCollection();
    ['mongo','connector','kafka'].forEach((x,i) => setTimeout(() => pulseDot(x), i*250));
  } catch(err) { toast('Error: '+err.message, 'error'); }
}

async function delDoc(id) {
  if (!confirm(`Delete document ${id}?`)) return;
  try {
    const res = await fetch(`/api/mongo/${curCol}/${id}`, {method:'DELETE'});
    const j = await res.json();
    if (!res.ok) throw new Error(j.detail);
    toast('Deleted — Kafka delete event triggered.', 'success');
    loadCollection();
    pulseDot('mongo');
  } catch(err) { toast('Delete error: '+err.message, 'error'); }
}

// ── pipeline runner ────────────────────────────────────────────────────────
function selectMode(mode) {
  pMode = mode;
  ['batch','transform','streaming'].forEach(m => document.getElementById('mc-'+m).classList.toggle('selected', m === mode));
  document.getElementById('cfg-timeout').disabled = mode !== 'batch';
  document.getElementById('cfg-auto').disabled = mode !== 'streaming';
}

function togglePipeline() { pRunning ? stopPipeline() : startPipeline(); }

function startPipeline() {
  const params = new URLSearchParams({
    mode: pMode,
    timeout: document.getElementById('cfg-timeout').value,
    auto_transform: document.getElementById('cfg-auto').value,
  });
  document.getElementById('log-con').innerHTML = '';
  pRunning = true;
  const btn = document.getElementById('run-btn');
  btn.textContent = '■ Stop';
  btn.classList.add('running');

  pESS = new EventSource('/api/pipeline/run?' + params);
  pESS.onmessage = ev => {
    if (ev.data === '__DONE__') { stopPipeline(); appendLog('✓ Pipeline complete.', 'done'); toast('Pipeline finished!', 'success'); loadStats(); return; }
    let text; try { text = JSON.parse(ev.data); } catch { text = ev.data; }
    const cls = text.includes('[ERROR]') || text.includes('Error') ? 'err'
              : text.includes('[LOAD]') || text.includes('[TRANSFORM]') || text.includes('[CONSUMER]') ? 'info' : '';
    appendLog(text, cls);
    // pulse relevant stages
    if (text.includes('CONSUMER')) pulseDot('consumer');
    if (text.includes('Bronze') || text.includes('bronze')) pulseDot('bronze');
    if (text.includes('TRANSFORM') || text.includes('transform')) pulseDot('transform');
    if (text.includes('LOAD') || text.includes('silver') || text.includes('gold')) { pulseDot('silver'); pulseDot('pg'); }
  };
  pESS.onerror = () => { stopPipeline(); appendLog('[Connection lost]', 'err'); };
}

function stopPipeline() {
  if (pESS) { pESS.close(); pESS = null; }
  pRunning = false;
  const btn = document.getElementById('run-btn');
  btn.textContent = '▶ Run Pipeline';
  btn.classList.remove('running');
}

function appendLog(text, cls='') {
  const con = document.getElementById('log-con');
  const el = document.createElement('div');
  el.className = 'log-line ' + cls;
  el.textContent = text;
  con.appendChild(el);
  con.scrollTop = con.scrollHeight;
}

function clearLog() {
  document.getElementById('log-con').innerHTML = '<div class="log-line" style="color:#4f8ef7">Ready.</div>';
}

// ── semantic search ────────────────────────────────────────────────────────
function switchSearch(type) {
  curSearch = type;
  document.querySelectorAll('#srch-tabs .tab').forEach((t,i)=>t.classList.toggle('active',['products','customers'][i]===type));
  document.getElementById('srch-input').value = '';
  document.getElementById('srch-results').innerHTML = '';
  closeDd();
  document.getElementById('srch-input').placeholder = type === 'products' ? 'e.g. wireless, laptop, book…' : 'e.g. John, Seattle, gmail…';
}

document.getElementById('srch-input').addEventListener('input', () => {
  const q = document.getElementById('srch-input').value.trim();
  clearTimeout(debTimer);
  if (q.length < 1) { closeDd(); return; }
  debTimer = setTimeout(() => fetchSugs(q), 180);
});

document.getElementById('srch-input').addEventListener('keydown', ev => {
  const items = document.querySelectorAll('#srch-dd .sug-item');
  if (ev.key === 'ArrowDown') { ev.preventDefault(); kbdI = Math.min(kbdI+1, items.length-1); updKbd(items); }
  else if (ev.key === 'ArrowUp') { ev.preventDefault(); kbdI = Math.max(kbdI-1,-1); updKbd(items); }
  else if (ev.key === 'Enter') { if (kbdI>=0 && sugs[kbdI]) document.getElementById('srch-input').value = sugs[kbdI].label; closeDd(); runSearch(); }
  else if (ev.key === 'Escape') closeDd();
});

document.addEventListener('click', ev => { if (!ev.target.closest('.srch-wrap')) closeDd(); });
function updKbd(items) { items.forEach((el,i)=>el.classList.toggle('active',i===kbdI)); }

async function fetchSugs(q) {
  const data = await fetch(`/api/autocomplete/${curSearch}?q=${encodeURIComponent(q)}`).then(r=>r.json());
  sugs = data.map(item => ({
    label: curSearch === 'products' ? item.product_name : item.full_name,
    meta:  curSearch === 'products' ? `${item.category} · $${parseFloat(item.price).toFixed(2)}` : `${item.city} · ${item.email}`,
    score: item.score != null ? item.score : null,
  }));
  kbdI = -1;
  const dd = document.getElementById('srch-dd');
  if (!sugs.length) { dd.classList.remove('open'); return; }
  dd.innerHTML = sugs.map((s,i) => `<div class="sug-item" onmousedown="selSug(${i})"><span>${esc(s.label)}</span><div style="display:flex;align-items:center;gap:8px"><span style="color:#64748b;font-size:.75rem">${esc(s.meta)}</span>${s.score!=null?`<span style="color:#4f8ef7;font-size:.72rem;font-weight:700;flex-shrink:0">${s.score}</span>`:''}</div></div>`).join('');
  dd.classList.add('open');
}

function selSug(i) { document.getElementById('srch-input').value = sugs[i].label; closeDd(); runSearch(); }
function closeDd() { const dd=document.getElementById('srch-dd'); dd.classList.remove('open'); dd.innerHTML=''; kbdI=-1; }

async function runSearch() {
  const q = document.getElementById('srch-input').value.trim();
  if (!q) return;
  closeDd();
  document.getElementById('srch-results').innerHTML = '<div class="empty">Searching…</div>';
  try {
    const data = await fetch(`/api/search/${curSearch}?q=${encodeURIComponent(q)}&limit=10`).then(r=>r.json());
    if (!data.results || !data.results.length) {
      document.getElementById('srch-results').innerHTML = '<div class="empty">No results found.</div>'; return;
    }
    document.getElementById('srch-results').innerHTML = data.results.map(r => {
      const sim = parseFloat(r.similarity);
      const pct = Math.min(Math.round(sim*100), 100);
      const title = curSearch === 'products' ? r.product_name : r.full_name;
      const meta  = curSearch === 'products' ? `${r.category} · $${parseFloat(r.price).toFixed(2)}` : `${r.city} · ${r.email}`;
      return `<div class="res-card">
        <div><div class="res-name">${esc(title)}</div><div class="res-meta">${esc(meta)}</div></div>
        <div class="res-right">
          <div class="res-sim">${(sim*100).toFixed(1)}%</div>
          <div style="font-size:.64rem;color:#64748b">similarity</div>
          <div class="res-bar" style="width:${pct}%"></div>
        </div>
      </div>`;
    }).join('');
  } catch(e) { document.getElementById('srch-results').innerHTML = '<div class="empty">Search error. Is pgvector loaded?</div>'; }
}

// ── Metabase sync ──────────────────────────────────────────────────────────
async function syncMetabase() {
  toast('Triggering Metabase sync…', 'info');
  try {
    const res = await fetch('/api/metabase/sync', {method:'POST'});
    const j = await res.json();
    if (!res.ok) throw new Error(j.detail);
    toast('Metabase sync triggered. Dashboard will refresh shortly.', 'success');
    pulseDot('metabase');
  } catch(e) { toast('Sync failed: '+e.message, 'error'); }
}

// ── auto-refresh ───────────────────────────────────────────────────────────
setInterval(() => {
  checkHealth();
  if (curPage === 'home') { loadStats(); loadEvents(); }
  if (curPage === 'admin') loadStats();
}, 8000);

// ── init ───────────────────────────────────────────────────────────────────
checkHealth();
nav('home');
selectMode('batch');
</script>
</body>
</html>"""
