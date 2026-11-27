#!/usr/bin/env python3
"""Reverse CDC Sync Guardrail: Candidate DB -> Primary DB during Stage 4 canary write cutover."""

import argparse
import json
import os
from pathlib import Path
import sqlite3

DEFAULT_CANDIDATE_DB_PATH = os.getenv("SHADOW_DB_PATH", "/data/shadow/orders.db")
DEFAULT_PRIMARY_DB_PATH = os.getenv("PRIMARY_DB_PATH", "/data/primary/orders.db")

ORDER_COLUMNS = (
    "order_id",
    "customer_name",
    "amount",
    "tax",
    "total",
    "status",
    "items_json",
    "created_at",
    "updated_at",
)


def _read_orders_map(db_path: str) -> dict[str, tuple]:
    path = Path(db_path)
    if not path.exists():
        return {}
    with sqlite3.connect(str(path)) as conn:
        exists = conn.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='orders'"
        ).fetchone()
        if not exists:
            return {}
        rows = conn.execute(
            f"SELECT {', '.join(ORDER_COLUMNS)} FROM orders"
        ).fetchall()
    return {str(row[0]): tuple(row) for row in rows}


def _row_signature(row: tuple) -> tuple:
    """Comparable business + timestamp signature for change detection."""
    return row


class ReverseSyncGuardrail:
    """Incrementally replicates Candidate DB writes (POST/PUT/DELETE) back to Primary DB.

    During Stage 4 canary cutover, Candidate and Primary use disjoint auto-increment ID ranges
    (Primary: 10001+, Candidate: 50001+) so newly created orders never collide. This guardrail
    tracks the last-synced Candidate snapshot so that:
    - Newly created or updated rows in Candidate DB are upserted into Primary DB.
    - Rows deleted from Candidate DB are deleted from Primary DB.
    - Primary-only rows (never present in Candidate DB) are left untouched.
    """

    def __init__(self, candidate_db_path: str, primary_db_path: str) -> None:
        self.candidate_db_path = candidate_db_path
        self.primary_db_path = primary_db_path
        self._last_synced: dict[str, tuple] = _read_orders_map(candidate_db_path)

    def sync_once(self) -> dict:
        """Apply incremental Candidate -> Primary changes and return sync summary."""
        current_candidate = _read_orders_map(self.candidate_db_path)
        current_primary = _read_orders_map(self.primary_db_path)

        upserts: list[tuple] = []
        upserted_ids: list[str] = []
        id_collisions = 0

        for order_id, row in current_candidate.items():
            prev = self._last_synced.get(order_id)
            if prev is None:
                # Newly observed in Candidate: check for unexpected Primary collision
                existing_primary = current_primary.get(order_id)
                if existing_primary is not None and existing_primary != row:
                    id_collisions += 1
                upserts.append(row)
                upserted_ids.append(order_id)
            elif _row_signature(prev) != _row_signature(row):
                upserts.append(row)
                upserted_ids.append(order_id)

        deleted_ids: list[str] = [
            order_id for order_id in self._last_synced if order_id not in current_candidate
        ]

        if upserts or deleted_ids:
            with sqlite3.connect(self.primary_db_path) as conn:
                for row in upserts:
                    conn.execute(
                        """
                        INSERT INTO orders (
                            order_id, customer_name, amount, tax, total, status, items_json, created_at, updated_at
                        )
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
                        row,
                    )
                for order_id in deleted_ids:
                    conn.execute("DELETE FROM orders WHERE order_id = ?", (order_id,))
                conn.commit()

        self._last_synced = current_candidate

        return {
            "synced_upserts": len(upserts),
            "synced_deletes": len(deleted_ids),
            "id_collisions": id_collisions,
            "upserted_ids": sorted(upserted_ids),
            "deleted_ids": sorted(deleted_ids),
        }


def verify_reverse_sync_consistency(
    candidate_db_path: str,
    primary_db_path: str,
    expected_order_ids: list[str] | None = None,
    deleted_order_ids: list[str] | None = None,
) -> dict:
    """Assert that expected Candidate orders exist identically in Primary DB and deleted ones are gone."""
    candidate_map = _read_orders_map(candidate_db_path)
    primary_map = _read_orders_map(primary_db_path)

    checked_ids = expected_order_ids if expected_order_ids is not None else list(candidate_map.keys())
    mismatches: list[dict] = []

    for oid in checked_ids:
        c_row = candidate_map.get(oid)
        p_row = primary_map.get(oid)
        if c_row is None or p_row is None or c_row != p_row:
            mismatches.append({"order_id": oid, "candidate": c_row, "primary": p_row})

    for oid in deleted_order_ids or []:
        if oid in primary_map or oid in candidate_map:
            mismatches.append(
                {
                    "order_id": oid,
                    "candidate": candidate_map.get(oid),
                    "primary": primary_map.get(oid),
                    "reason": "expected_deleted",
                }
            )

    if mismatches:
        raise AssertionError(f"Reverse sync consistency check failed: {mismatches}")

    return {
        "consistent": True,
        "checked_orders": len(checked_ids),
        "verified_deleted": len(deleted_order_ids or []),
    }


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Run a one-shot Candidate DB -> Primary DB reverse sync check."
    )
    parser.add_argument("--candidate-db", default=DEFAULT_CANDIDATE_DB_PATH)
    parser.add_argument("--primary-db", default=DEFAULT_PRIMARY_DB_PATH)
    args = parser.parse_args()

    guardrail = ReverseSyncGuardrail(args.candidate_db, args.primary_db)
    # Full catch-up when invoked as one-shot CLI
    guardrail._last_synced = {}
    summary = guardrail.sync_once()
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
