#!/usr/bin/env python3
"""Baseline snapshot initialization for Primary DB and Candidate Shadow DB."""

import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sqlite3
import urllib.request

DEFAULT_PRIMARY_DB_PATH = os.getenv("PRIMARY_DB_PATH", "/data/primary/orders.db")
DEFAULT_SHADOW_DB_PATH = os.getenv("SHADOW_DB_PATH", "/data/shadow/orders.db")
DEFAULT_PRIMARY_ADMIN_URL = os.getenv("PRIMARY_ADMIN_URL", "http://127.0.0.1:18081")
DEFAULT_CANDIDATE_ADMIN_URL = os.getenv("CANDIDATE_ADMIN_URL", "http://127.0.0.1:18082")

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

DEFAULT_BASELINE_ORDERS: list[dict] = [
    {
        "order_id": "baseline-1001",
        "customer_name": "Customer-baseline-1001",
        "amount": 1000,
        "tax": 50,
        "total": 1050,
        "status": "PAID",
        "items": [{"sku": "SKU-01", "qty": 2, "price": 500}],
    },
    {
        "order_id": "baseline-1002",
        "customer_name": "Customer-baseline-1002",
        "amount": 2000,
        "tax": 100,
        "total": 2100,
        "status": "CREATED",
        "items": [{"sku": "SKU-02", "qty": 1, "price": 2000}],
    },
]


def init_sqlite_db(
    db_path: str,
    baseline_orders: list[dict] | None = None,
    start_id: int = 10001,
) -> list[dict]:
    """Reset a SQLite database to the identical baseline orders snapshot."""
    orders = baseline_orders if baseline_orders is not None else DEFAULT_BASELINE_ORDERS
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    now = datetime.now(timezone.utc).isoformat()

    with sqlite3.connect(str(path)) as conn:
        conn.execute("DROP TABLE IF EXISTS orders")
        conn.execute("DROP TABLE IF EXISTS id_seq")
        conn.executescript(SCHEMA_SQL)
        conn.execute("INSERT INTO id_seq (name, next_val) VALUES ('orders', ?)", (start_id,))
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
    return orders


def reset_both_dbs(
    primary_db_path: str = DEFAULT_PRIMARY_DB_PATH,
    shadow_db_path: str = DEFAULT_SHADOW_DB_PATH,
    baseline_orders: list[dict] | None = None,
) -> dict:
    """Reset both local Primary and Candidate Shadow SQLite databases."""
    p_orders = init_sqlite_db(primary_db_path, baseline_orders, start_id=10001)
    s_orders = init_sqlite_db(shadow_db_path, baseline_orders, start_id=50001)
    return {
        "primary_db_path": primary_db_path,
        "shadow_db_path": shadow_db_path,
        "baseline_count": len(p_orders),
        "shadow_count": len(s_orders),
    }


def reset_via_http(
    primary_url: str = DEFAULT_PRIMARY_ADMIN_URL,
    candidate_url: str = DEFAULT_CANDIDATE_ADMIN_URL,
    baseline_orders: list[dict] | None = None,
) -> dict:
    """Reset both Primary and Candidate Shadow DBs via their HTTP admin reset endpoints."""
    orders = DEFAULT_BASELINE_ORDERS if baseline_orders is None else baseline_orders
    payload = json.dumps({"orders": orders}).encode("utf-8")
    results = {}
    for role, base_url in (("primary", primary_url), ("candidate", candidate_url)):
        req = urllib.request.Request(
            f"{base_url.rstrip('/')}/_admin/db/reset",
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=10) as resp:
            results[role] = json.loads(resp.read().decode("utf-8"))
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description="Reset Primary and Candidate Shadow DBs to baseline.")
    parser.add_argument("--mode", choices=["http", "sqlite"], default="http")
    parser.add_argument("--primary-url", default=DEFAULT_PRIMARY_ADMIN_URL)
    parser.add_argument("--candidate-url", default=DEFAULT_CANDIDATE_ADMIN_URL)
    parser.add_argument("--primary-db", default=DEFAULT_PRIMARY_DB_PATH)
    parser.add_argument("--shadow-db", default=DEFAULT_SHADOW_DB_PATH)
    args = parser.parse_args()

    if args.mode == "http":
        res = reset_via_http(args.primary_url, args.candidate_url)
    else:
        res = reset_both_dbs(args.primary_db, args.shadow_db)
    print(json.dumps(res, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
