"""State store abstraction with in-memory and Redis backends for the Diff Engine."""

from abc import ABC, abstractmethod
import json
import math
import os
import threading
from typing import Any

import redis
from redis.cluster import ClusterNode, RedisCluster
from redis.sentinel import Sentinel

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
DEFAULT_TTL_BUFFER_SECONDS = 30

KEY_PENDING_PREFIX = "diff:pending:"
KEY_PENDING_TYPE_PREFIX = "diff:pending_type:"
KEY_PENDING_TYPE_READ = f"{KEY_PENDING_TYPE_PREFIX}{TRAFFIC_TYPE_READ}"
KEY_PENDING_TYPE_WRITE = f"{KEY_PENDING_TYPE_PREFIX}{TRAFFIC_TYPE_WRITE}"
KEY_DEADLINES = "diff:deadlines"
KEY_STATS = "diff:stats"
KEY_RESULTS = "diff:results"
KEY_MISMATCHES = "diff:mismatches"

# Single-key Lua script (KEYS[1] = diff:pending:{request_id}) so it is Redis Cluster hash-slot safe.
UPSERT_AND_PAIR_LUA = """
local key = KEYS[1]
local role = ARGV[1]
local opposite_role = ARGV[2]
local traffic_type = ARGV[3]
local payload = ARGV[4]
local now = ARGV[5]
local expire_seconds = tonumber(ARGV[6])

local opposite_payload = redis.call('HGET', key, opposite_role)
if opposite_payload then
    redis.call('DEL', key)
    return opposite_payload
end

redis.call('HSET', key, role, payload)
local existing_type = redis.call('HGET', key, 'traffic_type')
if (not existing_type) or (traffic_type == 'write') then
    redis.call('HSET', key, 'traffic_type', traffic_type)
end
if redis.call('HEXISTS', key, 'first_seen') == 0 then
    redis.call('HSET', key, 'first_seen', now)
end
if expire_seconds and expire_seconds > 0 then
    redis.call('EXPIRE', key, expire_seconds)
end
return nil
""".strip()

# Single-key Lua script (KEYS[1] = diff:deadlines) so it is Redis Cluster hash-slot safe.
CLAIM_EXPIRED_LUA = """
local deadlines_key = KEYS[1]
local now = ARGV[1]
local limit = tonumber(ARGV[2])

local candidates
if limit and limit > 0 then
    candidates = redis.call('ZRANGEBYSCORE', deadlines_key, '-inf', now, 'LIMIT', 0, limit)
else
    candidates = redis.call('ZRANGEBYSCORE', deadlines_key, '-inf', now)
end

local claimed = {}
for _, req_id in ipairs(candidates) do
    if redis.call('ZREM', deadlines_key, req_id) == 1 then
        table.insert(claimed, req_id)
    end
end
return claimed
""".strip()

# Single-key Lua script (KEYS[1] = diff:pending:{request_id}) to atomically read and delete pending data.
POP_PENDING_LUA = """
local key = KEYS[1]
local data = redis.call('HGETALL', key)
if #data == 0 then
    return nil
end
redis.call('DEL', key)
return data
""".strip()


def empty_verdict_counts() -> dict[str, int]:
    """Return a zero-initialized verdict counter mapping."""
    return {verdict: 0 for verdict in VERDICTS}


def _normalize_traffic_type(traffic_type: str | None) -> str:
    """Return a valid traffic type, defaulting to read."""
    return traffic_type if traffic_type in TRAFFIC_TYPES else TRAFFIC_TYPE_READ


def _decode_str(value: Any) -> str:
    """Decode bytes values from Redis responses as UTF-8 strings."""
    return value.decode("utf-8") if isinstance(value, bytes) else str(value)


def _filter_and_limit_results(
    items: list[dict[str, Any]],
    limit: int,
    traffic_type: str | None = None,
    verdict: str | None = None,
) -> list[dict[str, Any]]:
    """Filter comparison results by traffic_type/verdict and keep the latest limit items."""
    filtered = items
    if traffic_type:
        filtered = [r for r in filtered if r.get("traffic_type") == traffic_type]
    if verdict:
        filtered = [r for r in filtered if r.get("verdict") == verdict]
    if limit > 0:
        filtered = filtered[-limit:]
    return filtered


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
        return _filter_and_limit_results(items, limit, traffic_type, verdict)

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


def _parse_host_port_list(raw: str, env_var: str) -> list[tuple[str, int]]:
    """Parse a comma-separated list of host:port entries."""
    nodes: list[tuple[str, int]] = []
    for item in raw.split(","):
        entry = item.strip()
        if not entry:
            continue
        if ":" not in entry:
            raise ValueError(f"Invalid {env_var} entry {entry!r}; expected 'host:port'")
        host, port_str = entry.rsplit(":", 1)
        host = host.strip()
        if not host:
            raise ValueError(f"Invalid {env_var} entry {entry!r}; host is empty")
        try:
            port = int(port_str.strip())
        except ValueError as exc:
            raise ValueError(f"Invalid port in {env_var} entry {entry!r}") from exc
        nodes.append((host, port))
    if not nodes:
        raise ValueError(f"{env_var} must specify at least one 'host:port' node")
    return nodes


def create_redis_client_from_env() -> Any:
    """Create a Redis client configured via environment variables.

    Supports:
    - REDIS_MODE=standalone (default): uses REDIS_URL (default redis://localhost:6379/0)
    - REDIS_MODE=cluster: uses REDIS_CLUSTER_NODES (comma-separated host:port)
    - REDIS_MODE=sentinel: uses REDIS_SENTINEL_NODES and REDIS_SENTINEL_MASTER
    """
    mode = os.getenv("REDIS_MODE", "standalone").strip().lower()
    password = os.getenv("REDIS_PASSWORD") or None
    db = int(os.getenv("REDIS_DB", "0"))

    if mode == "standalone":
        url = os.getenv("REDIS_URL", "redis://localhost:6379/0").strip()
        kwargs: dict[str, Any] = {"decode_responses": True}
        if password is not None:
            kwargs["password"] = password
        return redis.Redis.from_url(url, **kwargs)

    if mode == "cluster":
        raw_nodes = os.getenv("REDIS_CLUSTER_NODES", "")
        parsed = _parse_host_port_list(raw_nodes, "REDIS_CLUSTER_NODES")
        startup_nodes = [ClusterNode(host, port) for host, port in parsed]
        kwargs = {
            "startup_nodes": startup_nodes,
            "decode_responses": True,
        }
        if password is not None:
            kwargs["password"] = password
        return RedisCluster(**kwargs)

    if mode == "sentinel":
        raw_nodes = os.getenv("REDIS_SENTINEL_NODES", "")
        sentinels = _parse_host_port_list(raw_nodes, "REDIS_SENTINEL_NODES")
        master_name = os.getenv("REDIS_SENTINEL_MASTER", "mymaster").strip()
        sentinel_password = os.getenv("REDIS_SENTINEL_PASSWORD") or None
        sentinel_kwargs: dict[str, Any] = {}
        if sentinel_password is not None:
            sentinel_kwargs["password"] = sentinel_password
        master_kwargs: dict[str, Any] = {
            "db": db,
            "decode_responses": True,
        }
        if password is not None:
            master_kwargs["password"] = password
        sentinel = Sentinel(
            sentinels,
            sentinel_kwargs=sentinel_kwargs or None,
            **master_kwargs,
        )
        return sentinel.master_for(master_name, **master_kwargs)

    raise ValueError(
        f"Unsupported REDIS_MODE: {mode!r} (supported: 'standalone', 'cluster', 'sentinel')"
    )


class RedisStateStore(DiffStateStore):
    """Redis-backed state store for multi-instance atomic pairing and cluster-consistent stats."""

    def __init__(
        self,
        client: Any | None = None,
        *,
        max_results: int = DEFAULT_MAX_RESULTS,
        ttl_buffer_seconds: int = DEFAULT_TTL_BUFFER_SECONDS,
    ) -> None:
        self._client = client if client is not None else create_redis_client_from_env()
        self._max_results = max_results
        self._ttl_buffer_seconds = ttl_buffer_seconds
        self._upsert_and_pair_script = self._client.register_script(UPSERT_AND_PAIR_LUA)
        self._claim_expired_script = self._client.register_script(CLAIM_EXPIRED_LUA)
        self._pop_pending_script = self._client.register_script(POP_PENDING_LUA)

    @staticmethod
    def _pending_key(req_id: str) -> str:
        return f"{KEY_PENDING_PREFIX}{req_id}"

    @staticmethod
    def _pending_type_key(traffic_type: str) -> str:
        return f"{KEY_PENDING_TYPE_PREFIX}{traffic_type}"

    @staticmethod
    def _counter_field(role: str, traffic_type: str) -> str:
        if traffic_type == TRAFFIC_TYPE_WRITE:
            return "total_write_primary" if role == "primary" else "total_write_candidate"
        return "total_primary" if role == "primary" else "total_candidate"

    @staticmethod
    def _decode_json_item(raw: Any) -> dict[str, Any]:
        return json.loads(_decode_str(raw))

    def _clear_pending_type_index(self, req_id: str) -> None:
        self._client.srem(KEY_PENDING_TYPE_READ, req_id)
        self._client.srem(KEY_PENDING_TYPE_WRITE, req_id)

    def upsert_and_pair(
        self,
        req_id: str,
        role: str,
        traffic_type: str,
        payload: dict[str, Any],
        now: float,
        ttl_seconds: float,
    ) -> tuple[dict[str, Any], dict[str, Any]] | None:
        if role not in ("primary", "candidate"):
            raise ValueError(f"Unsupported role: {role!r}")
        normalized_type = _normalize_traffic_type(traffic_type)
        opposite_role = "candidate" if role == "primary" else "primary"
        expire_seconds = max(1, int(math.ceil(ttl_seconds)) + self._ttl_buffer_seconds)
        payload_json = json.dumps(payload, ensure_ascii=False)
        pending_key = self._pending_key(req_id)

        self._client.hincrby(KEY_STATS, self._counter_field(role, normalized_type), 1)

        # Execute the single-key atomic Lua script BEFORE mutating diff:deadlines or
        # diff:pending_type:* so a sweeper can never claim a deadline before the pending
        # hash exists, and paired arrivals never leave orphan deadline/index entries.
        opposite_raw = self._upsert_and_pair_script(
            keys=[pending_key],
            args=[
                role,
                opposite_role,
                normalized_type,
                payload_json,
                str(now),
                str(expire_seconds),
            ],
        )

        if opposite_raw is None:
            self._client.sadd(self._pending_type_key(normalized_type), req_id)
            if normalized_type == TRAFFIC_TYPE_WRITE:
                self._client.srem(KEY_PENDING_TYPE_READ, req_id)
            self._client.zadd(KEY_DEADLINES, {req_id: float(now) + float(ttl_seconds)}, nx=True)
            # If the opposite side paired and deleted the pending hash between Lua and
            # index/deadline registration, clean up the stale entries immediately.
            if not self._client.hexists(pending_key, role):
                self._client.zrem(KEY_DEADLINES, req_id)
                self._clear_pending_type_index(req_id)
            return None

        self._client.zrem(KEY_DEADLINES, req_id)
        self._clear_pending_type_index(req_id)
        opposite_payload = self._decode_json_item(opposite_raw)
        if role == "primary":
            return payload, opposite_payload
        return opposite_payload, payload

    @staticmethod
    def _decode_hgetall(raw_pairs: Any) -> dict[str, str]:
        if not raw_pairs:
            return {}
        if isinstance(raw_pairs, dict):
            return {_decode_str(k): _decode_str(v) for k, v in raw_pairs.items()}
        it = iter(raw_pairs)
        return {_decode_str(k): _decode_str(v) for k, v in zip(it, it)}

    def claim_expired(
        self,
        now: float,
        ttl_seconds: float,
        batch_size: int = 100,
    ) -> list[dict[str, Any]]:
        del ttl_seconds  # Deadlines are stored as first_seen + ttl_seconds in diff:deadlines.
        raw_ids = self._claim_expired_script(
            keys=[KEY_DEADLINES],
            args=[str(float(now)), str(int(batch_size))],
        )
        if not raw_ids:
            return []

        expired: list[dict[str, Any]] = []
        for raw_id in raw_ids:
            req_id = _decode_str(raw_id)
            raw_fields = self._pop_pending_script(keys=[self._pending_key(req_id)], args=[])
            self._clear_pending_type_index(req_id)
            if not raw_fields:
                continue

            fields = self._decode_hgetall(raw_fields)
            primary_raw = fields.get("primary")
            candidate_raw = fields.get("candidate")
            first_seen_raw = fields.get("first_seen")
            expired.append(
                {
                    "request_id": req_id,
                    "primary": self._decode_json_item(primary_raw) if primary_raw is not None else None,
                    "candidate": (
                        self._decode_json_item(candidate_raw) if candidate_raw is not None else None
                    ),
                    "traffic_type": fields.get("traffic_type"),
                    "first_seen": float(first_seen_raw) if first_seen_raw is not None else None,
                }
            )
        return expired

    def _rpush_bounded(self, key: str, serialized: str) -> None:
        self._client.rpush(key, serialized)
        if self._max_results > 0:
            self._client.ltrim(key, -self._max_results, -1)

    def record_result(self, result: dict[str, Any]) -> None:
        verdict = result["verdict"]
        traffic_type = _normalize_traffic_type(result.get("traffic_type"))
        payload_json = json.dumps(result, ensure_ascii=False)

        self._client.hincrby(KEY_STATS, f"verdict:{traffic_type}:{verdict}", 1)
        self._rpush_bounded(KEY_RESULTS, payload_json)
        if verdict in MISMATCH_VERDICTS:
            self._rpush_bounded(KEY_MISMATCHES, payload_json)

    def _read_stats_snapshot(self) -> tuple[dict[str, int], dict[str, dict[str, Any]], int]:
        raw_stats = self._client.hgetall(KEY_STATS)
        stats_int: dict[str, int] = {
            _decode_str(k): int(_decode_str(v))
            for k, v in raw_stats.items()
        }

        pending_by_type = {
            TRAFFIC_TYPE_READ: int(self._client.scard(KEY_PENDING_TYPE_READ)),
            TRAFFIC_TYPE_WRITE: int(self._client.scard(KEY_PENDING_TYPE_WRITE)),
        }

        by_traffic_type: dict[str, dict[str, Any]] = {}
        for ttype, p_key, c_key in (
            (TRAFFIC_TYPE_READ, "total_primary", "total_candidate"),
            (TRAFFIC_TYPE_WRITE, "total_write_primary", "total_write_candidate"),
        ):
            verdicts = {
                verdict: stats_int.get(f"verdict:{ttype}:{verdict}", 0)
                for verdict in VERDICTS
            }
            by_traffic_type[ttype] = {
                "total_primary": stats_int.get(p_key, 0),
                "total_candidate": stats_int.get(c_key, 0),
                "total_compared": sum(verdicts.values()),
                "pending_count": pending_by_type[ttype],
                "verdicts": verdicts,
            }

        total_pending = pending_by_type[TRAFFIC_TYPE_READ] + pending_by_type[TRAFFIC_TYPE_WRITE]
        return stats_int, by_traffic_type, total_pending

    def get_stats(self) -> dict[str, Any]:
        stats_int, by_traffic_type, total_pending = self._read_stats_snapshot()
        combined_verdicts = {
            verdict: (
                by_traffic_type[TRAFFIC_TYPE_READ]["verdicts"][verdict]
                + by_traffic_type[TRAFFIC_TYPE_WRITE]["verdicts"][verdict]
            )
            for verdict in VERDICTS
        }
        return {
            "total_primary": stats_int.get("total_primary", 0),
            "total_candidate": stats_int.get("total_candidate", 0),
            "total_write_primary": stats_int.get("total_write_primary", 0),
            "total_write_candidate": stats_int.get("total_write_candidate", 0),
            "pending_count": total_pending,
            "verdicts": combined_verdicts,
            "by_traffic_type": by_traffic_type,
        }

    def get_results(
        self,
        limit: int = 50,
        traffic_type: str | None = None,
        verdict: str | None = None,
    ) -> list[dict[str, Any]]:
        if not traffic_type and not verdict and limit > 0:
            raw_items = self._client.lrange(KEY_RESULTS, -limit, -1)
            return [self._decode_json_item(item) for item in raw_items]

        raw_items = self._client.lrange(KEY_RESULTS, 0, -1)
        items = [self._decode_json_item(item) for item in raw_items]
        return _filter_and_limit_results(items, limit, traffic_type, verdict)

    def get_report(self, limit: int = 100) -> dict[str, Any]:
        _, summary, _ = self._read_stats_snapshot()
        if limit > 0:
            raw_mismatches = self._client.lrange(KEY_MISMATCHES, -limit, -1)
        else:
            raw_mismatches = self._client.lrange(KEY_MISMATCHES, 0, -1)
        mismatches = [self._decode_json_item(item) for item in raw_mismatches]
        return {
            "summary": summary,
            "mismatch_count": len(mismatches),
            "mismatches": mismatches,
        }

    def reset(self) -> None:
        # Delete keys individually to remain Redis Cluster hash-slot safe.
        for key in list(self._client.scan_iter(match=f"{KEY_PENDING_PREFIX}*")):
            self._client.delete(key)
        for fixed_key in (
            KEY_PENDING_TYPE_READ,
            KEY_PENDING_TYPE_WRITE,
            KEY_DEADLINES,
            KEY_STATS,
            KEY_RESULTS,
            KEY_MISMATCHES,
        ):
            self._client.delete(fixed_key)


def create_state_store(
    backend: str | None = None,
    *,
    max_results: int = DEFAULT_MAX_RESULTS,
    redis_client: Any | None = None,
) -> DiffStateStore:
    """Create a DiffStateStore instance selected by STATE_STORE_BACKEND."""
    selected = (
        backend if backend is not None else os.getenv("STATE_STORE_BACKEND", "memory")
    ).strip().lower()
    if selected == "memory":
        return InMemoryStateStore(max_results=max_results)
    if selected == "redis":
        return RedisStateStore(client=redis_client, max_results=max_results)
    raise ValueError(
        f"Unsupported STATE_STORE_BACKEND: {selected!r} (supported: 'memory', 'redis')"
    )
