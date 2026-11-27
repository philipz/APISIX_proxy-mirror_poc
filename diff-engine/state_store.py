"""State store abstraction and in-memory backend for the Diff Engine."""

from abc import ABC, abstractmethod
import os
import threading
from typing import Any

TRAFFIC_TYPE_READ = "read"
TRAFFIC_TYPE_WRITE = "write"
TRAFFIC_TYPES = (TRAFFIC_TYPE_READ, TRAFFIC_TYPE_WRITE)

VERDICT_EXACT_MATCH = "EXACT_MATCH"
VERDICT_NOISE_ONLY_DIFF = "NOISE_ONLY_DIFF"
VERDICT_BUSINESS_MISMATCH = "BUSINESS_MISMATCH"
VERDICT_SHADOW_MISSING = "SHADOW_MISSING_OR_TIMEOUT"
VERDICTS = (
    VERDICT_EXACT_MATCH,
    VERDICT_NOISE_ONLY_DIFF,
    VERDICT_BUSINESS_MISMATCH,
    VERDICT_SHADOW_MISSING,
)
MISMATCH_VERDICTS = (VERDICT_BUSINESS_MISMATCH, VERDICT_SHADOW_MISSING)

DEFAULT_MAX_RESULTS = 2000


def empty_verdict_counts() -> dict[str, int]:
    """Return a zero-initialized verdict counter mapping."""
    return {verdict: 0 for verdict in VERDICTS}


def _normalize_traffic_type(traffic_type: str | None) -> str:
    """Return a valid traffic type, defaulting to read."""
    return traffic_type if traffic_type in TRAFFIC_TYPES else TRAFFIC_TYPE_READ


class DiffStateStore(ABC):
    """Unified state storage interface for Diff Engine pairing, stats, and results."""

    @abstractmethod
    def upsert_and_pair(
        self,
        req_id: str,
        role: str,
        traffic_type: str,
        payload: dict[str, Any],
        now: float,
        ttl_seconds: float,
    ) -> tuple[dict[str, Any], dict[str, Any]] | None:
        """Record an incoming message and return (primary, candidate) once paired."""

    @abstractmethod
    def claim_expired(
        self,
        now: float,
        ttl_seconds: float,
        batch_size: int = 100,
    ) -> list[dict[str, Any]]:
        """Atomically claim pending entries whose age has reached ttl_seconds."""

    @abstractmethod
    def record_result(self, result: dict[str, Any]) -> None:
        """Record a comparison verdict into counters, results, and mismatch lists."""

    @abstractmethod
    def get_stats(self) -> dict[str, Any]:
        """Return aggregated statistics separated by read and write traffic."""

    @abstractmethod
    def get_results(
        self,
        limit: int = 50,
        traffic_type: str | None = None,
        verdict: str | None = None,
    ) -> list[dict[str, Any]]:
        """Return latest comparison results with optional traffic_type and verdict filters."""

    @abstractmethod
    def get_report(self, limit: int = 100) -> dict[str, Any]:
        """Return structured read/write summary and latest mismatch details."""

    @abstractmethod
    def reset(self) -> None:
        """Clear all pending items, counters, results, and mismatch lists."""


class InMemoryStateStore(DiffStateStore):
    """Thread-safe in-memory state store backend for local development and unit tests."""

    def __init__(self, max_results: int = DEFAULT_MAX_RESULTS) -> None:
        self._max_results = max_results
        self._lock = threading.Lock()
        self._pending: dict[str, dict[str, Any]] = {}
        self._results: list[dict[str, Any]] = []
        self._mismatches: list[dict[str, Any]] = []
        self._stats: dict[str, Any] = self._initial_stats()

    @staticmethod
    def _initial_stats() -> dict[str, Any]:
        return {
            "total_primary": 0,
            "total_candidate": 0,
            "total_write_primary": 0,
            "total_write_candidate": 0,
            "verdicts": empty_verdict_counts(),
            "verdicts_by_type": {
                traffic_type: empty_verdict_counts() for traffic_type in TRAFFIC_TYPES
            },
        }

    def upsert_and_pair(
        self,
        req_id: str,
        role: str,
        traffic_type: str,
        payload: dict[str, Any],
        now: float,
        ttl_seconds: float,
    ) -> tuple[dict[str, Any], dict[str, Any]] | None:
        del ttl_seconds  # In-memory expiry is evaluated against first_seen in claim_expired.
        if role not in ("primary", "candidate"):
            raise ValueError(f"Unsupported role: {role!r}")
        normalized_type = _normalize_traffic_type(traffic_type)

        with self._lock:
            if normalized_type == TRAFFIC_TYPE_WRITE:
                if role == "primary":
                    self._stats["total_write_primary"] += 1
                else:
                    self._stats["total_write_candidate"] += 1
            else:
                if role == "primary":
                    self._stats["total_primary"] += 1
                else:
                    self._stats["total_candidate"] += 1

            entry = self._pending.setdefault(
                req_id,
                {
                    "first_seen": now,
                    "traffic_type": normalized_type,
                },
            )
            if normalized_type == TRAFFIC_TYPE_WRITE:
                entry["traffic_type"] = TRAFFIC_TYPE_WRITE
            entry[role] = payload

            if "primary" in entry and "candidate" in entry:
                completed = self._pending.pop(req_id)
                return completed["primary"], completed["candidate"]
        return None

    def claim_expired(
        self,
        now: float,
        ttl_seconds: float,
        batch_size: int = 100,
    ) -> list[dict[str, Any]]:
        expired: list[dict[str, Any]] = []
        with self._lock:
            for req_id, entry in list(self._pending.items()):
                if now - entry["first_seen"] >= ttl_seconds:
                    popped = self._pending.pop(req_id)
                    expired.append(
                        {
                            "request_id": req_id,
                            "primary": popped.get("primary"),
                            "candidate": popped.get("candidate"),
                            "traffic_type": popped.get("traffic_type"),
                            "first_seen": popped.get("first_seen"),
                        }
                    )
                    if batch_size > 0 and len(expired) >= batch_size:
                        break
        return expired

    def _append_bounded(self, items: list[dict[str, Any]], item: dict[str, Any]) -> None:
        items.append(item)
        if self._max_results > 0 and len(items) > self._max_results:
            del items[: len(items) - self._max_results]

    def record_result(self, result: dict[str, Any]) -> None:
        verdict = result["verdict"]
        traffic_type = _normalize_traffic_type(result.get("traffic_type"))

        with self._lock:
            self._stats["verdicts"][verdict] = self._stats["verdicts"].get(verdict, 0) + 1
            type_verdicts = self._stats["verdicts_by_type"].setdefault(
                traffic_type, empty_verdict_counts()
            )
            type_verdicts[verdict] = type_verdicts.get(verdict, 0) + 1

            self._append_bounded(self._results, result)
            if verdict in MISMATCH_VERDICTS:
                self._append_bounded(self._mismatches, result)

    def _summarize_traffic_type_locked(
        self, traffic_type: str, primary_key: str, candidate_key: str
    ) -> dict[str, Any]:
        verdicts = dict(self._stats["verdicts_by_type"][traffic_type])
        pending_count = sum(
            1
            for entry in self._pending.values()
            if entry.get("traffic_type", TRAFFIC_TYPE_READ) == traffic_type
        )
        return {
            "total_primary": self._stats[primary_key],
            "total_candidate": self._stats[candidate_key],
            "total_compared": sum(verdicts.values()),
            "pending_count": pending_count,
            "verdicts": verdicts,
        }

    def _build_traffic_summary_locked(self) -> dict[str, dict[str, Any]]:
        return {
            TRAFFIC_TYPE_READ: self._summarize_traffic_type_locked(
                TRAFFIC_TYPE_READ, "total_primary", "total_candidate"
            ),
            TRAFFIC_TYPE_WRITE: self._summarize_traffic_type_locked(
                TRAFFIC_TYPE_WRITE, "total_write_primary", "total_write_candidate"
            ),
        }

    def get_stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "total_primary": self._stats["total_primary"],
                "total_candidate": self._stats["total_candidate"],
                "total_write_primary": self._stats["total_write_primary"],
                "total_write_candidate": self._stats["total_write_candidate"],
                "pending_count": len(self._pending),
                "verdicts": dict(self._stats["verdicts"]),
                "by_traffic_type": self._build_traffic_summary_locked(),
            }

    def get_results(
        self,
        limit: int = 50,
        traffic_type: str | None = None,
        verdict: str | None = None,
    ) -> list[dict[str, Any]]:
        with self._lock:
            items = list(self._results)
        if traffic_type:
            items = [r for r in items if r.get("traffic_type") == traffic_type]
        if verdict:
            items = [r for r in items if r.get("verdict") == verdict]
        if limit > 0:
            items = items[-limit:]
        return items

    def get_report(self, limit: int = 100) -> dict[str, Any]:
        with self._lock:
            summary = self._build_traffic_summary_locked()
            mismatches = list(self._mismatches)
        if limit > 0:
            mismatches = mismatches[-limit:]
        return {
            "summary": summary,
            "mismatch_count": len(mismatches),
            "mismatches": mismatches,
        }

    def reset(self) -> None:
        with self._lock:
            self._pending.clear()
            self._results.clear()
            self._mismatches.clear()
            self._stats = self._initial_stats()


def create_state_store(
    backend: str | None = None,
    *,
    max_results: int = DEFAULT_MAX_RESULTS,
) -> DiffStateStore:
    """Create a DiffStateStore instance selected by STATE_STORE_BACKEND."""
    selected = (
        backend if backend is not None else os.getenv("STATE_STORE_BACKEND", "memory")
    ).strip().lower()
    if selected == "memory":
        return InMemoryStateStore(max_results=max_results)
    raise ValueError(
        f"Unsupported STATE_STORE_BACKEND: {selected!r} (supported: 'memory')"
    )
