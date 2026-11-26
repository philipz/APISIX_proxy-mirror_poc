"""Mock legacy JSP service acting as the Primary upstream."""

from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import uuid
from fastapi import FastAPI, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse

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
    updated_at TEXT NOT NULL
);
"""


def _db_path() -> str:
    return os.getenv("PRIMARY_DB_PATH", "/data/primary/orders.db")


def _ensure_schema(db_path: str) -> None:
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with sqlite3.connect(str(path)) as conn:
        conn.execute(SCHEMA_SQL)
        conn.commit()


def _upsert_order(order_id: str, data: dict, method: str) -> dict:
    db_path = _db_path()
    _ensure_schema(db_path)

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
    updated_at = datetime.now(timezone.utc).isoformat()

    with sqlite3.connect(db_path) as conn:
        conn.execute(
            """
            INSERT INTO orders (order_id, customer_name, amount, tax, total, status, items_json, updated_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(order_id) DO UPDATE SET
                customer_name = excluded.customer_name,
                amount = excluded.amount,
                tax = excluded.tax,
                total = excluded.total,
                status = excluded.status,
                items_json = excluded.items_json,
                updated_at = excluded.updated_at
            """,
            (order_id, customer_name, amount, tax, total, status, items_json, updated_at),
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
        conn.execute(SCHEMA_SQL)
        for order in orders:
            items_json = json.dumps(order.get("items", []), ensure_ascii=False, sort_keys=True)
            conn.execute(
                """
                INSERT INTO orders (order_id, customer_name, amount, tax, total, status, items_json, updated_at)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?)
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
                ),
            )
        conn.commit()
    return {"status": "reset", "db_path": db_path, "count": len(orders)}


@app.get("/legacy/api/orders/{order_id}")
async def get_order(order_id: str, request: Request) -> JSONResponse:
    """Return legacy JSON order payload."""
    payload = _build_order(order_id)
    req_id = request.headers.get("x-request-id", "")
    return JSONResponse(content=payload, headers={"X-Primary-Req-Id": req_id})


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
        return JSONResponse(
            content={
                "ok": True,
                "orderId": order_id,
                "method": request.method,
                "bytes": len(body),
                "serverTime": datetime.now(timezone.utc).isoformat(),
            }
        )

    try:
        data = json.loads(body.decode("utf-8")) if body else {}
        if not isinstance(data, dict):
            data = {}
    except (UnicodeDecodeError, json.JSONDecodeError):
        data = {}

    persisted = _upsert_order(order_id, data, request.method)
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
