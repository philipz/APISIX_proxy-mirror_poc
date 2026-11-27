"""Mock legacy JSP service acting as the Primary upstream."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import uuid
from fastapi import FastAPI, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
import httpx

app = FastAPI(title="Mock Legacy JSP (Primary)")

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS orders (
    order_id TEXT PRIMARY KEY,
    customer_name TEXT NOT NULL,
    amount INTEGER NOT NULL,
    tax INTEGER NOT NULL,
    total INTEGER NOT NULL,
    status TEXT NOT NULL,
    items_json TEXT NOT NULL,
    created_at TEXT NOT NULL DEFAULT '',
    updated_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS id_seq (
    name TEXT PRIMARY KEY,
    next_val INTEGER NOT NULL
);
"""

DEFAULT_START_ID = 10001


def _db_path() -> str:
    return os.getenv("PRIMARY_DB_PATH", "/data/primary/orders.db")


def _ensure_schema(db_path: str, start_id: int = DEFAULT_START_ID) -> None:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(str(path)) as conn:
        conn.executescript(SCHEMA_SQL)
        cols = {row[1] for row in conn.execute("PRAGMA table_info(orders)").fetchall()}
        if "created_at" not in cols:
            conn.execute("ALTER TABLE orders ADD COLUMN created_at TEXT NOT NULL DEFAULT ''")
        conn.execute(
            "INSERT OR IGNORE INTO id_seq (name, next_val) VALUES ('orders', ?)",
            (start_id,),
        )
        conn.commit()


def _next_order_id(db_path: str) -> str:
    _ensure_schema(db_path)
    with sqlite3.connect(db_path) as conn:
        conn.execute("BEGIN IMMEDIATE")
        row = conn.execute("SELECT next_val FROM id_seq WHERE name = 'orders'").fetchone()
        next_val = int(row[0]) if row else DEFAULT_START_ID
        while conn.execute("SELECT 1 FROM orders WHERE order_id = ?", (str(next_val),)).fetchone():
            next_val += 1
        conn.execute("UPDATE id_seq SET next_val = ? WHERE name = 'orders'", (next_val + 1,))
        conn.commit()
    return str(next_val)


def _upsert_order(order_id: str, data: dict, method: str) -> dict:
    db_path = _db_path()
    _ensure_schema(db_path)

    with sqlite3.connect(db_path) as conn:
        existing = conn.execute(
            "SELECT created_at FROM orders WHERE order_id = ?",
            (order_id,),
        ).fetchone()

        now = datetime.now(timezone.utc).isoformat()
        created_at = existing[0] if existing and existing[0] else now

        customer_name = str(data.get("customerName") or f"Customer-{order_id}")
        items = data.get("items")
        if not isinstance(items, list):
            qty = int(data.get("qty", 2))
            items = [{"sku": "SKU-01", "qty": qty, "price": 500}]
        amount = int(data.get("amount", 1000))
        tax = int(data.get("tax", round(amount * 0.05)))
        total = int(data.get("total", amount + tax))
        default_status = "CREATED" if method == "POST" else "UPDATED"
        status = str(data.get("status") or default_status)
        items_json = json.dumps(items, ensure_ascii=False, sort_keys=True)

        conn.execute(
            """
            INSERT INTO orders (order_id, customer_name, amount, tax, total, status, items_json, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(order_id) DO UPDATE SET
                customer_name = excluded.customer_name,
                amount = excluded.amount,
                tax = excluded.tax,
                total = excluded.total,
                status = excluded.status,
                items_json = excluded.items_json,
                updated_at = excluded.updated_at
            """,
            (order_id, customer_name, amount, tax, total, status, items_json, created_at, now),
        )
        conn.commit()

    return {
        "orderId": order_id,
        "customerName": customer_name,
        "amount": amount,
        "tax": tax,
        "total": total,
        "status": status,
        "items": items,
        "createdAt": created_at,
        "updatedAt": now,
    }


def _build_order(order_id: str) -> dict:
    """Build deterministic order payload plus dynamic noise fields."""
    return {
        "orderId": order_id,
        "customerName": f"Customer-{order_id}",
        "amount": 1000,
        "tax": 50,
        "total": 1050,
        "status": "PAID",
        "items": [{"sku": "SKU-01", "qty": 2, "price": 500}],
        "serverTime": datetime.now(timezone.utc).isoformat(),
        "traceId": str(uuid.uuid4()),
    }


@app.post("/_admin/db/reset")
async def reset_db(request: Request) -> dict:
    """Reset Primary SQLite orders table to the provided or empty baseline."""
    db_path = _db_path()
    Path(db_path).parent.mkdir(parents=True, exist_ok=True)
    body = await request.body()
    orders: list[dict] = []
    if body:
        try:
            parsed = json.loads(body.decode("utf-8"))
            orders = parsed.get("orders", [])
        except json.JSONDecodeError:
            orders = []

    now = datetime.now(timezone.utc).isoformat()
    with sqlite3.connect(db_path) as conn:
        conn.execute("DROP TABLE IF EXISTS orders")
        conn.execute("DROP TABLE IF EXISTS id_seq")
        conn.executescript(SCHEMA_SQL)
        conn.execute("INSERT INTO id_seq (name, next_val) VALUES ('orders', ?)", (DEFAULT_START_ID,))
        for order in orders:
            items_json = json.dumps(order.get("items", []), ensure_ascii=False, sort_keys=True)
            conn.execute(
                """
                INSERT INTO orders (order_id, customer_name, amount, tax, total, status, items_json, created_at, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    str(order["order_id"]),
                    str(order["customer_name"]),
                    int(order["amount"]),
                    int(order["tax"]),
                    int(order["total"]),
                    str(order["status"]),
                    items_json,
                    now,
                    now,
                ),
            )
        conn.commit()
    return {"status": "reset", "db_path": db_path, "count": len(orders)}


def _fetch_persisted_order(order_id: str) -> dict | None:
    db_path = _db_path()
    if not Path(db_path).exists():
        return None
    with sqlite3.connect(db_path) as conn:
        table_exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='orders'"
        ).fetchone()
        if not table_exists:
            return None
        row = conn.execute(
            """
            SELECT order_id, customer_name, amount, tax, total, status, items_json
            FROM orders WHERE order_id = ?
            """,
            (order_id,),
        ).fetchone()
    if row is None:
        return None
    return {
        "orderId": row[0],
        "customerName": row[1],
        "amount": row[2],
        "tax": row[3],
        "total": row[4],
        "status": row[5],
        "items": json.loads(row[6]),
        "serverTime": datetime.now(timezone.utc).isoformat(),
        "traceId": str(uuid.uuid4()),
    }


@app.get("/legacy/api/orders/{order_id}")
async def get_order(order_id: str, request: Request) -> JSONResponse:
    """Return legacy JSON order payload (from Primary DB if persisted, else deterministic default)."""
    payload = _fetch_persisted_order(order_id) or _build_order(order_id)
    req_id = request.headers.get("x-request-id", "")
    return JSONResponse(content=payload, headers={"X-Primary-Req-Id": req_id})


def _parse_json_dict(body: bytes) -> dict:
    try:
        data = json.loads(body.decode("utf-8")) if body else {}
        return data if isinstance(data, dict) else {}
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {}


def _post_side_effect(url: str, headers: dict[str, str], json_body: dict) -> None:
    try:
        httpx.post(url, headers=headers, json=json_body, timeout=1.5)
    except Exception:
        pass


def _emit_primary_side_effect(
    request: Request,
    method: str,
    order_id: str,
    persisted: dict | None = None,
) -> None:
    base_url = os.getenv("SIDE_EFFECT_URL", "").rstrip("/")
    req_id = request.headers.get("x-request-id", "")
    if not base_url or not req_id:
        return
    if method == "DELETE":
        body = {
            "effect_type": "mq_publish",
            "payload": {"event": "ORDER_CANCELLED", "orderId": order_id},
        }
    else:
        data = persisted or {}
        body = {
            "effect_type": "payment_charge",
            "payload": {
                "orderId": order_id,
                "customerName": data.get("customerName"),
                "amount": data.get("amount"),
                "total": data.get("total"),
                "status": data.get("status"),
                "channel": "PAYMENT_GATEWAY",
            },
        }
    _post_side_effect(f"{base_url}/_side-effects/capture/primary", {"X-Request-Id": req_id}, body)


@app.post("/legacy/api/orders")
async def create_order(request: Request) -> JSONResponse:
    """Create a new order with auto-incremented Primary ID."""
    body = await request.body()
    data = _parse_json_dict(body)
    order_id = _next_order_id(_db_path())
    persisted = _upsert_order(order_id, data, "POST")
    _emit_primary_side_effect(request, "POST", order_id, persisted)
    return JSONResponse(
        content={
            "ok": True,
            **persisted,
            "method": "POST",
            "bytes": len(body),
            "serverTime": datetime.now(timezone.utc).isoformat(),
        }
    )


@app.api_route("/legacy/api/orders/{order_id}", methods=["POST", "PUT", "DELETE"])
async def write_order(order_id: str, request: Request) -> JSONResponse:
    """Persist legacy state-mutating write endpoint to Primary SQLite DB."""
    body = await request.body()
    if request.method == "DELETE":
        db_path = _db_path()
        _ensure_schema(db_path)
        with sqlite3.connect(db_path) as conn:
            conn.execute("DELETE FROM orders WHERE order_id = ?", (order_id,))
            conn.commit()
        _emit_primary_side_effect(request, "DELETE", order_id)
        return JSONResponse(
            content={
                "ok": True,
                "orderId": order_id,
                "method": request.method,
                "bytes": len(body),
                "serverTime": datetime.now(timezone.utc).isoformat(),
            }
        )

    data = _parse_json_dict(body)
    persisted = _upsert_order(order_id, data, request.method)
    _emit_primary_side_effect(request, request.method, order_id, persisted)
    return JSONResponse(
        content={
            "ok": True,
            **persisted,
            "method": request.method,
            "bytes": len(body),
            "serverTime": datetime.now(timezone.utc).isoformat(),
        }
    )


@app.get("/legacy/order/detail.jsp", response_class=HTMLResponse)
async def get_order_detail_jsp(id: str = Query(default="1001")) -> HTMLResponse:
    """Return legacy JSP HTML table for semantic HTML-to-JSON diffing."""
    now = datetime.now(timezone.utc).isoformat()
    html = f"""<!DOCTYPE html>
<html lang="zh-Hant">
<head><meta charset="utf-8"><title>Order Detail {id}</title></head>
<body>
  <h1>訂單明細</h1>
  <span data-field="generatedAt">{now}</span>
  <table id="order-table">
    <tr><th>欄位</th><th>值</th></tr>
    <tr><td>訂單編號</td><td data-field="orderId">{id}</td></tr>
    <tr><td>金額</td><td data-field="amount">1050</td></tr>
    <tr><td>狀態</td><td data-field="status">PAID</td></tr>
  </table>
</body>
</html>"""
    return HTMLResponse(content=html)
