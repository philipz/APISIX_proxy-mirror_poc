"""Mock Spring Boot service acting as the Candidate upstream with fault injection."""

import asyncio
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
from typing import Literal
import uuid
from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse
import httpx
from pydantic import BaseModel

app = FastAPI(title="Mock Spring Boot (Candidate)")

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

DEFAULT_START_ID = 50001

_state = {
    "mode": "match",  # match | noise | mismatch | db_mismatch | slow | error | side_effect_mismatch
    "delay_ms": 5000,
    "read_requests": 0,
    "write_requests": 0,
    "replayed_write_requests": 0,
}


def _db_path() -> str:
    return os.getenv("SHADOW_DB_PATH", "/data/shadow/orders.db")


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
        conn.execute("UPDATE id_seq SET next_val = ? WHERE name = 'orders'", (next_val + 1,))
        conn.commit()
    return str(next_val)


def _upsert_order(order_id: str, data: dict, method: str, mode: str) -> dict:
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

        if mode == "mismatch":
            tax += 1
            total += 1
            status = "MISMATCHED"

        db_tax = tax + 1 if mode == "db_mismatch" else tax
        db_total = total + 1 if mode == "db_mismatch" else total
        db_status = "DB_MISMATCHED" if mode == "db_mismatch" else status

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
            (order_id, customer_name, amount, db_tax, db_total, db_status, items_json, created_at, now),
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


class BehaviorConfig(BaseModel):
    mode: Literal["match", "noise", "mismatch", "db_mismatch", "slow", "error", "side_effect_mismatch"] = "match"
    delay_ms: int = 5000


@app.post("/_mock/behavior")
async def set_behavior(cfg: BehaviorConfig) -> dict:
    """Dynamically configure Candidate response behavior for test scenarios."""
    _state["mode"] = cfg.mode
    _state["delay_ms"] = cfg.delay_ms
    return {
        "status": "updated",
        "mode": _state["mode"],
        "delay_ms": _state["delay_ms"],
    }


@app.get("/_mock/stats")
async def get_stats() -> dict:
    """Return observed request counts to verify zero shadow writes."""
    return dict(_state)


@app.post("/_mock/reset")
async def reset_stats() -> dict:
    """Reset counters and restore default match behavior."""
    _state["mode"] = "match"
    _state["delay_ms"] = 5000
    _state["read_requests"] = 0
    _state["write_requests"] = 0
    _state["replayed_write_requests"] = 0
    return {"status": "reset", **_state}


@app.post("/_admin/db/reset")
async def reset_db(request: Request) -> dict:
    """Reset Candidate Shadow SQLite orders table to the provided or empty baseline."""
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


async def _apply_fault_injection() -> JSONResponse | None:
    mode = _state["mode"]
    if mode == "slow":
        await asyncio.sleep(_state["delay_ms"] / 1000.0)
    elif mode == "error":
        return JSONResponse(status_code=500, content={"error": "Simulated Spring Boot 500"})
    return None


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


@app.get("/api/v1/orders/{order_id}")
@app.get("/legacy/api/orders/{order_id}")
async def get_order(order_id: str) -> JSONResponse:
    """Return Candidate order JSON payload (from Shadow DB if persisted, else deterministic default)."""
    _state["read_requests"] += 1
    fault_resp = await _apply_fault_injection()
    if fault_resp is not None:
        return fault_resp

    mode = _state["mode"]
    payload: dict = _fetch_persisted_order(order_id) or {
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

    if mode == "noise":
        payload["amount"] = f"{payload['amount']}.00"
    elif mode == "mismatch":
        payload["tax"] = int(payload["tax"]) + 1
        payload["total"] = int(payload["total"]) + 1
        payload.pop("customerName", None)

    return JSONResponse(content=payload)


@app.get("/api/v1/order/detail")
async def get_order_detail(id: str = Query(default="1001")) -> JSONResponse:
    """Return Candidate JSON corresponding to legacy /legacy/order/detail.jsp."""
    _state["read_requests"] += 1
    fault_resp = await _apply_fault_injection()
    if fault_resp is not None:
        return fault_resp

    mode = _state["mode"]
    payload = {
        "orderId": id,
        "amount": 1050,
        "status": "PAID",
        "generatedAt": datetime.now(timezone.utc).isoformat(),
    }
    if mode == "mismatch":
        payload["amount"] = 1051

    return JSONResponse(content=payload)


def _parse_json_dict(body: bytes) -> dict:
    try:
        data = json.loads(body.decode("utf-8")) if body else {}
        return data if isinstance(data, dict) else {}
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {}


def _track_write_origin(request: Request) -> None:
    is_replay_worker = request.headers.get("x-replay-worker", "").lower() == "true"
    if is_replay_worker:
        _state["replayed_write_requests"] += 1
    else:
        _state["write_requests"] += 1


def _post_side_effect(url: str, headers: dict[str, str], json_body: dict) -> None:
    try:
        httpx.post(url, headers=headers, json=json_body, timeout=1.5)
    except Exception:
        pass


def _emit_candidate_side_effect(
    request: Request,
    method: str,
    order_id: str,
    persisted: dict | None = None,
) -> None:
    adapter = os.getenv("SIDE_EFFECT_ADAPTER", "mock").lower()
    req_id = request.headers.get("x-request-id", "")
    if not req_id:
        return

    if adapter == "noop":
        return
    if adapter == "real":
        real_url = os.getenv("REAL_EXTERNAL_URL", "").rstrip("/")
        if not real_url:
            return
        target_url = real_url
    else:
        mock_base = os.getenv("SIDE_EFFECT_MOCK_URL", "").rstrip("/")
        if not mock_base:
            return
        target_url = f"{mock_base}/_side-effects/capture/candidate"

    if method == "DELETE":
        payload = {"event": "ORDER_CANCELLED", "orderId": order_id}
        effect_type = "mq_publish"
    else:
        data = persisted or {}
        payload = {
            "orderId": order_id,
            "customerName": data.get("customerName"),
            "amount": data.get("amount"),
            "total": data.get("total"),
            "status": data.get("status"),
            "channel": "PAYMENT_GATEWAY",
        }
        effect_type = "payment_charge"

    if _state["mode"] == "side_effect_mismatch":
        if effect_type == "mq_publish":
            payload["event"] = "ORDER_MISMATCHED"
        else:
            payload["amount"] = int(payload.get("amount") or 0) + 100
            payload["channel"] = "SHADOW_MISMATCH_PG"

    _post_side_effect(
        target_url,
        {"X-Request-Id": req_id},
        {"effect_type": effect_type, "payload": payload},
    )


@app.post("/api/v1/orders")
@app.post("/legacy/api/orders")
async def create_order(request: Request) -> JSONResponse:
    """Create a new order in Shadow DB with auto-incremented Candidate ID."""
    _track_write_origin(request)
    fault_resp = await _apply_fault_injection()
    if fault_resp is not None:
        return fault_resp

    body = await request.body()
    data = _parse_json_dict(body)
    order_id = _next_order_id(_db_path())
    persisted = _upsert_order(order_id, data, "POST", _state["mode"])
    _emit_candidate_side_effect(request, "POST", order_id, persisted)
    return JSONResponse(
        content={
            "ok": True,
            **persisted,
            "method": "POST",
            "bytes": len(body),
            "serverTime": datetime.now(timezone.utc).isoformat(),
        }
    )


@app.api_route("/api/v1/orders/{order_id}", methods=["POST", "PUT", "DELETE"])
@app.api_route("/legacy/api/orders/{order_id}", methods=["POST", "PUT", "DELETE"])
async def write_order(order_id: str, request: Request) -> JSONResponse:
    """Persist replayed writes to Shadow DB and track unexpected non-worker writes."""
    _track_write_origin(request)

    fault_resp = await _apply_fault_injection()
    if fault_resp is not None:
        return fault_resp

    body = await request.body()
    if request.method == "DELETE":
        db_path = _db_path()
        _ensure_schema(db_path)
        with sqlite3.connect(db_path) as conn:
            conn.execute("DELETE FROM orders WHERE order_id = ?", (order_id,))
            conn.commit()
        _emit_candidate_side_effect(request, "DELETE", order_id)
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
    persisted = _upsert_order(
        order_id,
        data,
        request.method,
        _state["mode"],
    )
    _emit_candidate_side_effect(request, request.method, order_id, persisted)
    return JSONResponse(
        content={
            "ok": True,
            **persisted,
            "method": request.method,
            "bytes": len(body),
            "serverTime": datetime.now(timezone.utc).isoformat(),
        }
    )
