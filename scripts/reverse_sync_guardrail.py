#!/usr/bin/env python3
"""Reverse CDC Sync Guardrail: Candidate DB -> Primary DB during Stage 4 canary write cutover."""

import argparse
from dataclasses import asdict, dataclass
import json
import os
from pathlib import Path
import sqlite3
import time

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


@dataclass(frozen=True)
class OrderRow:
    """Typed representation of a row in the orders table."""

    order_id: str
    customer_name: str
    amount: int
    tax: int
    total: int
    status: str
    items_json: str
    created_at: str
    updated_at: str

    @classmethod
    def from_db_row(cls, row: tuple) -> "OrderRow":
        return cls(
            order_id=str(row[0]),
            customer_name=str(row[1]),
            amount=int(row[2]),
            tax=int(row[3]),
            total=int(row[4]),
            status=str(row[5]),
            items_json=str(row[6]),
            created_at=str(row[7]),
            updated_at=str(row[8]),
        )

    def to_db_tuple(self) -> tuple:
        return (
            self.order_id,
            self.customer_name,
            self.amount,
            self.tax,
            self.total,
            self.status,
            self.items_json,
            self.created_at,
            self.updated_at,
        )

    @classmethod
    def from_dict(cls, data: dict) -> "OrderRow":
        return cls(
            order_id=str(data["order_id"]),
            customer_name=str(data["customer_name"]),
            amount=int(data["amount"]),
            tax=int(data["tax"]),
            total=int(data["total"]),
            status=str(data["status"]),
            items_json=str(data["items_json"]),
            created_at=str(data["created_at"]),
            updated_at=str(data["updated_at"]),
        )

    def to_dict(self) -> dict:
        return asdict(self)


def _read_orders_map(db_path: str) -> dict[str, OrderRow]:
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
    result: dict[str, OrderRow] = {}
    for raw_row in rows:
        order = OrderRow.from_db_row(raw_row)
        result[order.order_id] = order
    return result


def _load_state_file(state_path: Path) -> dict[str, OrderRow]:
    raw = json.loads(state_path.read_text(encoding="utf-8"))
    orders_raw = raw.get("orders", {})
    return {str(oid): OrderRow.from_dict(item) for oid, item in orders_raw.items()}


def _save_state_file(state_path: Path, snapshot: dict[str, OrderRow]) -> None:
    state_path.parent.mkdir(parents=True, exist_ok=True)
    payload = {"orders": {oid: row.to_dict() for oid, row in sorted(snapshot.items())}}
    tmp_path = state_path.with_suffix(state_path.suffix + ".tmp")
    tmp_path.write_text(json.dumps(payload, ensure_ascii=False, indent=2), encoding="utf-8")
    tmp_path.replace(state_path)


class ReverseSyncGuardrail:
    """Incrementally replicates Candidate DB writes (POST/PUT/DELETE) back to Primary DB.

    During Stage 4 canary cutover, Candidate and Primary use disjoint auto-increment ID ranges
    (Primary: 10001+, Candidate: 50001+) so newly created orders never collide. This guardrail
    captures the Candidate baseline snapshot upon initialization (or loads it from `state_file`)
    so that:
    - Unchanged baseline rows are never blindly re-upserted over Primary updates.
    - Newly created or modified rows on Candidate are upserted into Primary DB.
    - Rows deleted from Candidate DB are deleted from Primary DB.
    - Primary-owned rows with a conflicting ID newly created on Candidate are skipped (never clobbered).
    - Primary-only rows (never present in Candidate DB) are left untouched.
    """

    def __init__(
        self,
        candidate_db_path: str,
        primary_db_path: str,
        state_file: str | Path | None = None,
    ) -> None:
        self.candidate_db_path = candidate_db_path
        self.primary_db_path = primary_db_path
        self.state_file = Path(state_file) if state_file is not None else None

        if self.state_file is not None and self.state_file.exists():
            self._last_synced: dict[str, OrderRow] = _load_state_file(self.state_file)
        else:
            self._last_synced = _read_orders_map(candidate_db_path)
            if self.state_file is not None:
                _save_state_file(self.state_file, self._last_synced)

    def sync_once(self) -> dict:
        """Apply incremental Candidate -> Primary changes and return sync summary."""
        current_candidate = _read_orders_map(self.candidate_db_path)
        current_primary = _read_orders_map(self.primary_db_path)

        upserts: list[OrderRow] = []
        upserted_ids: list[str] = []
        skipped_ids: list[str] = []
        id_collisions = 0

        for order_id, row in current_candidate.items():
            prev = self._last_synced.get(order_id)
            if prev is None:
                # Newly observed in Candidate: guard against clobbering an existing Primary-owned row
                existing_primary = current_primary.get(order_id)
                if existing_primary is not None and existing_primary != row:
                    id_collisions += 1
                    skipped_ids.append(order_id)
                    continue
                upserts.append(row)
                upserted_ids.append(order_id)
            elif prev != row:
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
                        row.to_db_tuple(),
                    )
                for order_id in deleted_ids:
                    conn.execute("DELETE FROM orders WHERE order_id = ?", (order_id,))
                conn.commit()

        skipped_set = set(skipped_ids)
        self._last_synced = {
            oid: row for oid, row in current_candidate.items() if oid not in skipped_set
        }
        if self.state_file is not None:
            _save_state_file(self.state_file, self._last_synced)

        return {
            "synced_upserts": len(upserts),
            "synced_deletes": len(deleted_ids),
            "id_collisions": id_collisions,
            "upserted_ids": sorted(upserted_ids),
            "deleted_ids": sorted(deleted_ids),
            "skipped_ids": sorted(skipped_ids),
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
            mismatches.append(
                {
                    "order_id": oid,
                    "candidate": c_row.to_dict() if c_row else None,
                    "primary": p_row.to_dict() if p_row else None,
                }
            )

    for oid in deleted_order_ids or []:
        if oid in primary_map or oid in candidate_map:
            c_row = candidate_map.get(oid)
            p_row = primary_map.get(oid)
            mismatches.append(
                {
                    "order_id": oid,
                    "candidate": c_row.to_dict() if c_row else None,
                    "primary": p_row.to_dict() if p_row else None,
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
        description="Run Candidate DB -> Primary DB reverse sync guardrail (one-shot or continuous watch)."
    )
    parser.add_argument("--candidate-db", default=DEFAULT_CANDIDATE_DB_PATH)
    parser.add_argument("--primary-db", default=DEFAULT_PRIMARY_DB_PATH)
    parser.add_argument(
        "--state-file",
        default=None,
        help="Path to JSON state file persisting the last-synced Candidate snapshot across invocations.",
    )
    parser.add_argument(
        "--watch",
        action="store_true",
        help="Continuously poll Candidate DB and reverse-sync incremental changes to Primary DB.",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=1.0,
        help="Polling interval in seconds when --watch is enabled.",
    )
    parser.add_argument(
        "--max-cycles",
        type=int,
        default=0,
        help="Maximum polling cycles in --watch mode (0 = run until interrupted).",
    )
    args = parser.parse_args()

    guardrail = ReverseSyncGuardrail(
        args.candidate_db,
        args.primary_db,
        state_file=args.state_file,
    )

    if not args.watch:
        summary = guardrail.sync_once()
        print(json.dumps(summary, ensure_ascii=False, indent=2))
        return

    cycles = 0
    try:
        while True:
            summary = guardrail.sync_once()
            cycles += 1
            print(json.dumps({"cycle": cycles, **summary}, ensure_ascii=False), flush=True)
            if args.max_cycles > 0 and cycles >= args.max_cycles:
                break
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
