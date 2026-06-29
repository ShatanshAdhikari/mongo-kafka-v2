"""
Semantic Search API — exposes pgvector similarity search over HTTP.

Start:
    uvicorn api.search_api:app --reload --port 8000

Endpoints:
    GET /                                          Search UI (browser)
    GET /health
    GET /autocomplete/products?q=Wire              Fast prefix suggestions
    GET /autocomplete/customers?q=John             Fast prefix suggestions
    GET /search/products?q=wireless+headphones     Semantic search
    GET /search/customers?q=john+seattle           Semantic search
"""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import psycopg2
from contextlib import asynccontextmanager
from typing import Optional
from fastapi import FastAPI, Query, HTTPException
from fastapi.responses import HTMLResponse
from pgvector.psycopg2 import register_vector
from sentence_transformers import SentenceTransformer

from etl.config import DB_CONFIG, EMBEDDING_MODEL, PG_SCHEMA_SILVER


_model: Optional[SentenceTransformer] = None
_conn: Optional[psycopg2.extensions.connection] = None


def _get_conn():
    global _conn
    if _conn is None or _conn.closed:
        c = DB_CONFIG
        _conn = psycopg2.connect(
            host=c["host"], port=c["port"],
            dbname=c["dbname"], user=c["user"], password=c["password"],
        )
        register_vector(_conn)
    return _conn


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _model
    print(f"Loading embedding model: {EMBEDDING_MODEL} ...")
    _model = SentenceTransformer(EMBEDDING_MODEL)
    _get_conn()
    print("Search API ready.")
    yield
    if _conn and not _conn.closed:
        _conn.close()


app = FastAPI(
    title="Semantic Search API",
    description="pgvector cosine similarity search over Silver tables",
    version="1.0.0",
    lifespan=lifespan,
)


def _encode(query: str) -> list[float]:
    return _model.encode(query).tolist()


def _search(table: str, select_cols: str, limit: int, embedding: list[float]) -> list[dict]:
    conn = _get_conn()
    with conn.cursor() as cur:
        cur.execute(f"SET search_path TO {PG_SCHEMA_SILVER}, public")
        cur.execute(
            f"""
            SELECT {select_cols},
                   round((1 - (embedding <=> %s::vector))::numeric, 4) AS similarity
            FROM {PG_SCHEMA_SILVER}.{table}
            ORDER BY embedding <=> %s::vector
            LIMIT %s
            """,
            (embedding, embedding, limit),
        )
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


# ── Autocomplete (fast SQL ILIKE — no ML) ────────────────────────────────────

@app.get("/autocomplete/products", include_in_schema=False)
def autocomplete_products(q: str = Query(""), limit: int = Query(8, le=20)):
    if len(q.strip()) < 1:
        return []
    conn = _get_conn()
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT product_id, product_name, category, price
            FROM {PG_SCHEMA_SILVER}.products
            WHERE product_name ILIKE %s
            ORDER BY product_name
            LIMIT %s
            """,
            (f"%{q}%", limit),
        )
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


@app.get("/autocomplete/customers", include_in_schema=False)
def autocomplete_customers(q: str = Query(""), limit: int = Query(8, le=20)):
    if len(q.strip()) < 1:
        return []
    conn = _get_conn()
    with conn.cursor() as cur:
        cur.execute(
            f"""
            SELECT customer_id,
                   first_name || ' ' || last_name AS full_name,
                   email, city
            FROM {PG_SCHEMA_SILVER}.customers
            WHERE first_name ILIKE %s
               OR last_name  ILIKE %s
               OR email      ILIKE %s
               OR city       ILIKE %s
            ORDER BY last_name, first_name
            LIMIT %s
            """,
            (f"%{q}%", f"%{q}%", f"%{q}%", f"%{q}%", limit),
        )
        cols = [d[0] for d in cur.description]
        return [dict(zip(cols, row)) for row in cur.fetchall()]


# ── Semantic search ───────────────────────────────────────────────────────────

@app.get("/health")
def health():
    return {"status": "ok", "model": EMBEDDING_MODEL}


@app.get("/search/products")
def search_products(
    q: str = Query(..., description="Free-text search query"),
    limit: int = Query(5, ge=1, le=50, description="Number of results to return"),
):
    """Find products by semantic similarity to the query string."""
    if not q.strip():
        raise HTTPException(status_code=400, detail="Query cannot be empty")
    try:
        embedding = _encode(q)
        results = _search(
            table="products_vectors",
            select_cols="product_id, product_name, category, price",
            limit=limit,
            embedding=embedding,
        )
        return {"query": q, "results": results}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@app.get("/search/customers")
def search_customers(
    q: str = Query(..., description="Free-text search query (name, email, city)"),
    limit: int = Query(5, ge=1, le=50, description="Number of results to return"),
):
    """Find customers by semantic similarity to the query string."""
    if not q.strip():
        raise HTTPException(status_code=400, detail="Query cannot be empty")
    try:
        embedding = _encode(q)
        results = _search(
            table="customers_vectors",
            select_cols="customer_id, full_name, email, city",
            limit=limit,
            embedding=embedding,
        )
        return {"query": q, "results": results}
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


# ── Search UI ─────────────────────────────────────────────────────────────────

@app.get("/", response_class=HTMLResponse, include_in_schema=False)
def search_ui():
    return """<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8">
  <meta name="viewport" content="width=device-width, initial-scale=1.0">
  <title>Semantic Search</title>
  <style>
    * { box-sizing: border-box; margin: 0; padding: 0; }
    body { font-family: system-ui, sans-serif; background: #f5f5f5; color: #222; }

    header {
      background: #1a1a2e; color: #fff;
      padding: 20px 32px;
      display: flex; align-items: center; gap: 16px;
    }
    header h1 { font-size: 1.25rem; font-weight: 600; }
    header span { font-size: 0.8rem; opacity: 0.6; margin-left: 8px; }

    main { max-width: 860px; margin: 40px auto; padding: 0 16px; }

    .tabs { display: flex; gap: 8px; margin-bottom: 24px; }
    .tab {
      padding: 8px 20px; border-radius: 20px; border: 2px solid #1a1a2e;
      background: #fff; color: #1a1a2e; cursor: pointer; font-size: 0.9rem;
      font-weight: 500; transition: all 0.15s;
    }
    .tab.active { background: #1a1a2e; color: #fff; }

    .search-wrap { position: relative; margin-bottom: 24px; }
    input[type=text] {
      width: 100%; padding: 14px 100px 14px 18px;
      border: 2px solid #ddd; border-radius: 10px;
      font-size: 1rem; outline: none; background: #fff;
      transition: border-color 0.15s;
    }
    input[type=text]:focus { border-color: #1a1a2e; }

    .search-btn {
      position: absolute; right: 10px; top: 50%; transform: translateY(-50%);
      background: #1a1a2e; color: #fff; border: none;
      border-radius: 7px; padding: 8px 16px; cursor: pointer; font-size: 0.9rem;
      font-weight: 500;
    }
    .search-btn:hover { background: #2d2d52; }

    .dropdown {
      position: absolute; top: calc(100% + 4px); left: 0; right: 0;
      background: #fff; border: 1px solid #ddd; border-radius: 10px;
      box-shadow: 0 8px 24px rgba(0,0,0,0.1); z-index: 100;
      overflow: hidden; display: none;
    }
    .dropdown.open { display: block; }
    .suggestion {
      padding: 11px 18px; cursor: pointer;
      display: flex; justify-content: space-between; align-items: center;
      border-bottom: 1px solid #f0f0f0; transition: background 0.1s;
    }
    .suggestion:last-child { border-bottom: none; }
    .suggestion:hover, .suggestion.kbd-active { background: #f0f4ff; }
    .suggestion .sug-name { font-weight: 500; }
    .suggestion .sug-meta { font-size: 0.8rem; color: #888; }

    .results-label {
      font-size: 0.82rem; color: #888; margin-bottom: 12px;
      display: flex; align-items: center; gap: 8px;
    }
    .badge {
      background: #e8f0fe; color: #1a1a2e;
      border-radius: 12px; padding: 2px 10px; font-size: 0.75rem; font-weight: 600;
    }

    .card {
      background: #fff; border-radius: 10px; padding: 16px 20px;
      margin-bottom: 10px; border: 1px solid #eee;
      display: flex; justify-content: space-between; align-items: center;
      box-shadow: 0 1px 4px rgba(0,0,0,0.04);
    }
    .card .card-title { font-weight: 600; margin-bottom: 4px; }
    .card .card-sub { font-size: 0.82rem; color: #666; }
    .card .card-right { text-align: right; min-width: 80px; }
    .card .sim-pct { font-size: 1rem; font-weight: 700; color: #1a1a2e; }
    .card .sim-label { font-size: 0.72rem; color: #aaa; margin-top: 2px; }
    .sim-bar-wrap { width: 80px; height: 5px; background: #eee; border-radius: 3px; margin-top: 6px; }
    .sim-bar { height: 100%; border-radius: 3px; background: linear-gradient(90deg, #4f8ef7, #1a1a2e); }

    .empty { text-align: center; color: #aaa; padding: 40px 0; font-size: 0.95rem; }
    .spinner { text-align: center; padding: 30px; color: #aaa; }
  </style>
</head>
<body>

<header>
  <div>
    <h1>Semantic Search<span>pgvector · all-MiniLM-L6-v2</span></h1>
  </div>
</header>

<main>
  <div class="tabs">
    <button class="tab active" onclick="switchTab('products')">Products</button>
    <button class="tab" onclick="switchTab('customers')">Customers</button>
  </div>

  <div class="search-wrap">
    <input id="searchInput" type="text" placeholder="Type to search..." autocomplete="off" />
    <button class="search-btn" onclick="runSearch()">Search</button>
    <div class="dropdown" id="dropdown"></div>
  </div>

  <div id="results"></div>
</main>

<script>
  let currentTab = 'products';
  let debounceTimer = null;
  let kbdIndex = -1;
  let suggestions = [];

  const input    = document.getElementById('searchInput');
  const dropdown = document.getElementById('dropdown');
  const results  = document.getElementById('results');

  function switchTab(tab) {
    currentTab = tab;
    document.querySelectorAll('.tab').forEach((t, i) =>
      t.classList.toggle('active', ['products','customers'][i] === tab)
    );
    input.value = '';
    closeDropdown();
    results.innerHTML = '';
    input.placeholder = tab === 'products'
      ? 'e.g. Wireless, laptop, book...'
      : 'e.g. John, Seattle, gmail...';
    input.focus();
  }

  input.addEventListener('input', () => {
    const q = input.value.trim();
    clearTimeout(debounceTimer);
    if (q.length < 1) { closeDropdown(); return; }
    debounceTimer = setTimeout(() => fetchSuggestions(q), 180);
  });

  input.addEventListener('keydown', e => {
    const items = dropdown.querySelectorAll('.suggestion');
    if (e.key === 'ArrowDown') {
      e.preventDefault();
      kbdIndex = Math.min(kbdIndex + 1, items.length - 1);
      updateKbd(items);
    } else if (e.key === 'ArrowUp') {
      e.preventDefault();
      kbdIndex = Math.max(kbdIndex - 1, -1);
      updateKbd(items);
    } else if (e.key === 'Enter') {
      if (kbdIndex >= 0 && suggestions[kbdIndex]) {
        input.value = suggestions[kbdIndex].label;
      }
      closeDropdown();
      runSearch();
    } else if (e.key === 'Escape') {
      closeDropdown();
    }
  });

  document.addEventListener('click', e => {
    if (!e.target.closest('.search-wrap')) closeDropdown();
  });

  function updateKbd(items) {
    items.forEach((el, i) => el.classList.toggle('kbd-active', i === kbdIndex));
  }

  async function fetchSuggestions(q) {
    const res  = await fetch(`/autocomplete/${currentTab}?q=${encodeURIComponent(q)}`);
    const data = await res.json();
    suggestions = data.map(item => ({
      label: currentTab === 'products' ? item.product_name : item.full_name,
      meta:  currentTab === 'products'
        ? `${item.category} · $${parseFloat(item.price).toFixed(2)}`
        : `${item.city} · ${item.email}`,
    }));
    renderDropdown();
  }

  function renderDropdown() {
    kbdIndex = -1;
    if (!suggestions.length) { closeDropdown(); return; }
    dropdown.innerHTML = suggestions.map((s, i) => `
      <div class="suggestion" onmousedown="selectSuggestion(${i})">
        <span class="sug-name">${hl(s.label)}</span>
        <span class="sug-meta">${s.meta}</span>
      </div>
    `).join('');
    dropdown.classList.add('open');
  }

  function hl(text) {
    const q = input.value.trim();
    if (!q) return text;
    const re = new RegExp(`(${q.replace(/[.*+?^${}()|[\\]\\\\]/g, '\\\\$&')})`, 'gi');
    return text.replace(re, '<strong>$1</strong>');
  }

  function selectSuggestion(i) {
    input.value = suggestions[i].label;
    closeDropdown();
    runSearch();
  }

  function closeDropdown() {
    dropdown.classList.remove('open');
    dropdown.innerHTML = '';
    kbdIndex = -1;
  }

  async function runSearch() {
    const q = input.value.trim();
    if (!q) return;
    closeDropdown();
    results.innerHTML = '<div class="spinner">Searching...</div>';
    try {
      const res  = await fetch(`/search/${currentTab}?q=${encodeURIComponent(q)}&limit=10`);
      const data = await res.json();
      renderResults(data.results, q);
    } catch {
      results.innerHTML = '<div class="empty">Something went wrong.</div>';
    }
  }

  function renderResults(rows, q) {
    if (!rows || !rows.length) {
      results.innerHTML = '<div class="empty">No results found.</div>';
      return;
    }
    const noun = currentTab === 'products' ? 'products' : 'customers';
    results.innerHTML = `
      <div class="results-label">
        Semantic results for "<strong>${q}</strong>"
        <span class="badge">${rows.length} ${noun}</span>
      </div>
      ${rows.map(r => card(r)).join('')}
    `;
  }

  function card(r) {
    const sim = parseFloat(r.similarity);
    const pct = Math.min(Math.round(sim * 100), 100);
    const bar = `<div class="sim-bar-wrap"><div class="sim-bar" style="width:${pct}%"></div></div>`;
    const right = `
      <div class="card-right">
        <div class="sim-pct">${(sim * 100).toFixed(1)}%</div>
        <div class="sim-label">similarity</div>
        ${bar}
      </div>`;
    if (currentTab === 'products') {
      return `<div class="card">
        <div>
          <div class="card-title">${r.product_name}</div>
          <div class="card-sub">${r.category} &nbsp;·&nbsp; $${parseFloat(r.price).toFixed(2)}</div>
        </div>${right}</div>`;
    }
    return `<div class="card">
      <div>
        <div class="card-title">${r.full_name}</div>
        <div class="card-sub">${r.city} &nbsp;·&nbsp; ${r.email}</div>
      </div>${right}</div>`;
  }

  switchTab('products');
</script>
</body>
</html>"""
