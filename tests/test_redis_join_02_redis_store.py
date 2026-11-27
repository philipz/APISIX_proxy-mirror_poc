"""Tests for Redis Join Scaling Ticket 02: Redis Atomic Pairing and Cluster-Consistent Stats."""

from fnmatch import fnmatch
import importlib.util
import json
import math
from pathlib import Path
import shutil
import subprocess
import sys
import threading
import time
from typing import Any

from fastapi.testclient import TestClient
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent


def _assert_valid_lua_syntax(script: str) -> None:
    """Validate Lua source using tree-sitter-lua AST parsing (or luac -p fallback)."""
    try:
        import tree_sitter
        import tree_sitter_lua
    except ImportError:
        luac = shutil.which("luac")
        if luac is None:
            pytest.skip("Neither tree-sitter-lua nor luac is available for Lua syntax validation")
        proc = subprocess.run(
            [luac, "-p", "-"],
            input=script.encode("utf-8"),
            capture_output=True,
            check=False,
        )
        assert proc.returncode == 0, f"Lua syntax error: {proc.stderr.decode('utf-8', errors='replace')}"
        return

    language = tree_sitter.Language(tree_sitter_lua.language())
    parser = tree_sitter.Parser(language)
    tree = parser.parse(script.encode("utf-8"))
    assert not tree.root_node.has_error, f"Lua AST contains syntax errors:\n{tree.root_node.sexp()}"


def _load_module(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, REPO_ROOT / rel_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


class FakeRedis:
    """Thread-safe in-process Redis double supporting Hash/Set/List/ZSet/TTL/SCAN/Lua."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._data: dict[str, Any] = {}
        self._ttls: dict[str, int] = {}

    def hget(self, key: str, field: str) -> str | None:
        with self._lock:
            val = self._data.get(key)
            if not isinstance(val, dict):
                return None
            return val.get(field)

    def hset(self, key: str, field: str | None = None, value: Any = None, mapping: dict[str, Any] | None = None) -> int:
        with self._lock:
            bucket = self._data.setdefault(key, {})
            added = 0
            if field is not None:
                if field not in bucket:
                    added += 1
                bucket[field] = str(value)
            if mapping:
                for k, v in mapping.items():
                    if k not in bucket:
                        added += 1
                    bucket[k] = str(v)
            return added

    def hexists(self, key: str, field: str) -> int:
        with self._lock:
            val = self._data.get(key)
            return 1 if isinstance(val, dict) and field in val else 0

    def hgetall(self, key: str) -> dict[str, str]:
        with self._lock:
            val = self._data.get(key)
            return dict(val) if isinstance(val, dict) else {}

    def hincrby(self, key: str, field: str, amount: int = 1) -> int:
        with self._lock:
            bucket = self._data.setdefault(key, {})
            new_val = int(bucket.get(field, "0")) + int(amount)
            bucket[field] = str(new_val)
            return new_val

    def sadd(self, key: str, *values: str) -> int:
        with self._lock:
            bucket = self._data.setdefault(key, set())
            before = len(bucket)
            for v in values:
                bucket.add(str(v))
            return len(bucket) - before

    def srem(self, key: str, *values: str) -> int:
        with self._lock:
            bucket = self._data.get(key)
            if not isinstance(bucket, set):
                return 0
            removed = 0
            for v in values:
                if str(v) in bucket:
                    bucket.remove(str(v))
                    removed += 1
            return removed

    def scard(self, key: str) -> int:
        with self._lock:
            bucket = self._data.get(key)
            return len(bucket) if isinstance(bucket, set) else 0

    def smembers(self, key: str) -> set[str]:
        with self._lock:
            bucket = self._data.get(key)
            return set(bucket) if isinstance(bucket, set) else set()

    def zadd(self, key: str, mapping: dict[str, float], nx: bool = False) -> int:
        with self._lock:
            bucket = self._data.setdefault(key, {})
            added = 0
            for member, score in mapping.items():
                member_str = str(member)
                if member_str not in bucket:
                    bucket[member_str] = float(score)
                    added += 1
                elif not nx:
                    bucket[member_str] = float(score)
            return added

    def zrem(self, key: str, *members: str) -> int:
        with self._lock:
            bucket = self._data.get(key)
            if not isinstance(bucket, dict):
                return 0
            removed = 0
            for member in members:
                member_str = str(member)
                if member_str in bucket:
                    del bucket[member_str]
                    removed += 1
            return removed

    def zscore(self, key: str, member: str) -> float | None:
        with self._lock:
            bucket = self._data.get(key)
            if not isinstance(bucket, dict):
                return None
            return bucket.get(str(member))

    def zrangebyscore(
        self,
        key: str,
        min_score: float | str,
        max_score: float | str,
        start: int | None = None,
        num: int | None = None,
    ) -> list[str]:
        with self._lock:
            bucket = self._data.get(key)
            if not isinstance(bucket, dict):
                return []
            lo = float("-inf") if str(min_score) == "-inf" else float(min_score)
            hi = float("inf") if str(max_score) == "+inf" else float(max_score)
            matched = [
                (score, member)
                for member, score in bucket.items()
                if lo <= score <= hi
            ]
            matched.sort(key=lambda item: (item[0], item[1]))
            members = [member for _, member in matched]
            if start is not None and num is not None:
                if num <= 0:
                    return []
                return members[start : start + num]
            return members

    def zcard(self, key: str) -> int:
        with self._lock:
            bucket = self._data.get(key)
            return len(bucket) if isinstance(bucket, dict) else 0

    def rpush(self, key: str, *values: str) -> int:
        with self._lock:
            bucket = self._data.setdefault(key, [])
            for v in values:
                bucket.append(str(v))
            return len(bucket)

    @staticmethod
    def _normalize_slice_bounds(length: int, start: int, end: int) -> tuple[int, int] | None:
        """Normalize Redis inclusive list indices; return None when range is empty."""
        if start < 0:
            start = max(0, length + start)
        if end < 0:
            end = length + end
        if start > end or start >= length or end < 0:
            return None
        return start, end + 1

    def ltrim(self, key: str, start: int, end: int) -> bool:
        with self._lock:
            bucket = self._data.get(key)
            if not isinstance(bucket, list):
                return True
            bounds = self._normalize_slice_bounds(len(bucket), start, end)
            self._data[key] = [] if bounds is None else bucket[bounds[0] : bounds[1]]
            return True

    def lrange(self, key: str, start: int, end: int) -> list[str]:
        with self._lock:
            bucket = self._data.get(key)
            if not isinstance(bucket, list):
                return []
            bounds = self._normalize_slice_bounds(len(bucket), start, end)
            return [] if bounds is None else list(bucket[bounds[0] : bounds[1]])

    def expire(self, key: str, seconds: int) -> bool:
        with self._lock:
            if key not in self._data:
                return False
            self._ttls[key] = int(seconds)
            return True

    def ttl(self, key: str) -> int:
        with self._lock:
            if key not in self._data:
                return -2
            return self._ttls.get(key, -1)

    def delete(self, *keys: str) -> int:
        with self._lock:
            deleted = 0
            for key in keys:
                if key in self._data:
                    del self._data[key]
                    self._ttls.pop(key, None)
                    deleted += 1
            return deleted

    def scan_iter(self, match: str | None = None):
        with self._lock:
            keys = list(self._data.keys())
        for key in keys:
            if match is None or fnmatch(key, match):
                yield key

    def register_script(self, script: str):
        """Return a callable that faithfully executes supported single-key Lua scripts atomically."""
        _assert_valid_lua_syntax(script)

        if "ZRANGEBYSCORE" in script:

            def _execute_claim_expired(*, keys: list[str], args: list[Any]) -> list[str]:
                assert len(keys) == 1, "claim_expired Lua script must be single-key for Redis Cluster safety"
                deadlines_key = keys[0]
                now_val = float(args[0])
                limit = int(args[1]) if len(args) > 1 and args[1] is not None else 0

                with self._lock:
                    if limit > 0:
                        candidates = self.zrangebyscore(deadlines_key, "-inf", now_val, start=0, num=limit)
                    else:
                        candidates = self.zrangebyscore(deadlines_key, "-inf", now_val)
                    claimed: list[str] = []
                    for req_id in candidates:
                        if self.zrem(deadlines_key, req_id) == 1:
                            claimed.append(req_id)
                    return claimed

            return _execute_claim_expired

        if "HGETALL" in script:

            def _execute_pop_pending(*, keys: list[str], args: list[Any] | None = None) -> list[str] | None:
                del args
                assert len(keys) == 1, "pop_pending Lua script must be single-key for Redis Cluster safety"
                key = keys[0]
                with self._lock:
                    data = self.hgetall(key)
                    if not data:
                        return None
                    self.delete(key)
                    flat: list[str] = []
                    for field, value in data.items():
                        flat.append(field)
                        flat.append(value)
                    return flat

            return _execute_pop_pending

        def _execute_upsert_and_pair(*, keys: list[str], args: list[Any]) -> str | None:
            assert len(keys) == 1, "upsert_and_pair Lua script must be single-key for Redis Cluster safety"
            key = keys[0]
            role, opposite_role, traffic_type, payload, now_str, expire_str = [str(a) for a in args]
            expire_seconds = int(float(expire_str))

            with self._lock:
                opposite_payload = self.hget(key, opposite_role)
                if opposite_payload is not None:
                    self.delete(key)
                    return opposite_payload

                self.hset(key, role, payload)
                existing_type = self.hget(key, "traffic_type")
                if existing_type is None or traffic_type == "write":
                    self.hset(key, "traffic_type", traffic_type)
                if self.hexists(key, "first_seen") == 0:
                    self.hset(key, "first_seen", now_str)
                if expire_seconds > 0:
                    self.expire(key, expire_seconds)
                return None

        return _execute_upsert_and_pair


def test_create_state_store_supports_redis_backend_and_client_modes(monkeypatch) -> None:
    store_mod = _load_module("diff_state_store_t02_factory", "diff-engine/state_store.py")
    fake = FakeRedis()

    # Injected Redis client via factory
    monkeypatch.setenv("STATE_STORE_BACKEND", "redis")
    store = store_mod.create_state_store(redis_client=fake)
    assert isinstance(store, store_mod.RedisStateStore)
    assert isinstance(store, store_mod.DiffStateStore)

    # Standalone mode from env
    captured: dict[str, Any] = {}

    def fake_from_url(url: str, **kwargs):
        captured["standalone"] = (url, kwargs)
        return fake

    monkeypatch.setenv("REDIS_MODE", "standalone")
    monkeypatch.setenv("REDIS_URL", "redis://redis-test:6379/2")
    monkeypatch.delenv("REDIS_PASSWORD", raising=False)
    monkeypatch.setattr(store_mod.redis.Redis, "from_url", staticmethod(fake_from_url))
    client_standalone = store_mod.create_redis_client_from_env()
    assert client_standalone is fake
    assert captured["standalone"][0] == "redis://redis-test:6379/2"
    assert captured["standalone"][1]["decode_responses"] is True

    # Cluster mode from env
    class DummyCluster:
        def __init__(self, **kwargs):
            captured["cluster"] = kwargs

    monkeypatch.setenv("REDIS_MODE", "cluster")
    monkeypatch.setenv("REDIS_CLUSTER_NODES", "node1:6379, node2:6380")
    monkeypatch.setenv("REDIS_PASSWORD", "secret")
    monkeypatch.setattr(store_mod, "RedisCluster", DummyCluster)
    store_mod.create_redis_client_from_env()
    nodes = captured["cluster"]["startup_nodes"]
    assert [(n.host, n.port) for n in nodes] == [("node1", 6379), ("node2", 6380)]
    assert captured["cluster"]["password"] == "secret"
    assert captured["cluster"]["decode_responses"] is True

    # Sentinel mode from env (with both REDIS_PASSWORD and REDIS_SENTINEL_PASSWORD)
    class DummySentinel:
        def __init__(self, sentinels, sentinel_kwargs=None, **kwargs):
            captured["sentinel_init"] = (sentinels, sentinel_kwargs, kwargs)

        def master_for(self, service_name, **kwargs):
            captured["sentinel_master"] = (service_name, kwargs)
            return fake

    monkeypatch.setenv("REDIS_MODE", "sentinel")
    monkeypatch.setenv("REDIS_SENTINEL_NODES", "s1:26379,s2:26379")
    monkeypatch.setenv("REDIS_SENTINEL_MASTER", "diff-master")
    monkeypatch.setenv("REDIS_PASSWORD", "master-secret")
    monkeypatch.setenv("REDIS_SENTINEL_PASSWORD", "sentinel-secret")
    monkeypatch.setenv("REDIS_DB", "3")
    monkeypatch.setattr(store_mod, "Sentinel", DummySentinel)
    client_sentinel = store_mod.create_redis_client_from_env()
    assert client_sentinel is fake
    assert captured["sentinel_init"][0] == [("s1", 26379), ("s2", 26379)]
    assert captured["sentinel_init"][1] == {"password": "sentinel-secret"}
    assert captured["sentinel_init"][2]["password"] == "master-secret"
    assert captured["sentinel_init"][2]["db"] == 3
    assert captured["sentinel_init"][2]["decode_responses"] is True
    assert captured["sentinel_master"][0] == "diff-master"
    assert captured["sentinel_master"][1]["password"] == "master-secret"
    assert captured["sentinel_master"][1]["db"] == 3
    assert captured["sentinel_master"][1]["decode_responses"] is True

    # Invalid mode raises ValueError
    monkeypatch.setenv("REDIS_MODE", "unknown")
    with pytest.raises(ValueError, match="REDIS_MODE"):
        store_mod.create_redis_client_from_env()


def test_redis_state_store_upsert_and_pair_schema_ttl_and_lua_contract() -> None:
    store_mod = _load_module("diff_state_store_t02_pair", "diff-engine/state_store.py")
    fake = FakeRedis()
    store = store_mod.RedisStateStore(client=fake, ttl_buffer_seconds=30)

    # Lua script must pass real Lua syntax validation and be single-key (Cluster hash-slot safe)
    lua = store_mod.UPSERT_AND_PAIR_LUA
    _assert_valid_lua_syntax(lua)
    assert "KEYS[1]" in lua
    assert "KEYS[2]" not in lua

    p_read = {"role": "primary", "request": {"uri": "/api/v1/orders/1"}}
    c_read = {"role": "candidate", "request": {"uri": "/api/v1/orders/1"}}
    p_write = {"role": "primary", "event_type": "write_replay", "request": {"uri": "/legacy/api/orders"}}
    c_write = {"role": "candidate", "event_type": "write_replay", "request": {"uri": "/api/v1/orders"}}

    # Read: primary arrives first -> stored with TTL = ceil(15.2) + 30 = 46
    assert store.upsert_and_pair("r-1", "primary", "read", p_read, now=100.0, ttl_seconds=15.2) is None
    pending_hash = fake.hgetall("diff:pending:r-1")
    assert json.loads(pending_hash["primary"]) == p_read
    assert pending_hash["traffic_type"] == "read"
    assert pending_hash["first_seen"] == "100.0"
    assert fake.ttl("diff:pending:r-1") == math.ceil(15.2) + 30
    assert fake.smembers("diff:pending_type:read") == {"r-1"}

    # Read: candidate arrives -> atomic pair and cleanup
    paired_read = store.upsert_and_pair("r-1", "candidate", "read", c_read, now=101.0, ttl_seconds=15.2)
    assert paired_read == (p_read, c_read)
    assert fake.ttl("diff:pending:r-1") == -2
    assert fake.smembers("diff:pending_type:read") == set()

    # Write: candidate arrives first, then primary
    assert store.upsert_and_pair("w-1", "candidate", "write", c_write, now=102.0, ttl_seconds=15.0) is None
    assert fake.smembers("diff:pending_type:write") == {"w-1"}
    paired_write = store.upsert_and_pair("w-1", "primary", "write", p_write, now=103.0, ttl_seconds=15.0)
    assert paired_write == (p_write, c_write)
    assert fake.smembers("diff:pending_type:write") == set()

    stats = store.get_stats()
    assert stats["total_primary"] == 1
    assert stats["total_candidate"] == 1
    assert stats["total_write_primary"] == 1
    assert stats["total_write_candidate"] == 1
    assert stats["pending_count"] == 0

    # Ticket 02 claim_expired is a safe no-op returning []
    assert store.claim_expired(now=999.0, ttl_seconds=15.0, batch_size=100) == []


def test_redis_state_store_read_to_write_promotion_does_not_double_count_pending() -> None:
    store_mod = _load_module("diff_state_store_t02_promote", "diff-engine/state_store.py")
    fake = FakeRedis()
    store = store_mod.RedisStateStore(client=fake)

    assert (
        store.upsert_and_pair(
            "promo-1",
            "primary",
            "read",
            {"role": "primary", "stage": "read"},
            now=100.0,
            ttl_seconds=15.0,
        )
        is None
    )
    stats_before = store.get_stats()
    assert stats_before["pending_count"] == 1
    assert stats_before["by_traffic_type"]["read"]["pending_count"] == 1
    assert stats_before["by_traffic_type"]["write"]["pending_count"] == 0

    # Same request promoted from read -> write before opposite side arrives
    assert (
        store.upsert_and_pair(
            "promo-1",
            "primary",
            "write",
            {"role": "primary", "stage": "write"},
            now=101.0,
            ttl_seconds=15.0,
        )
        is None
    )
    stats_after = store.get_stats()
    assert stats_after["pending_count"] == 1
    assert stats_after["by_traffic_type"]["read"]["pending_count"] == 0
    assert stats_after["by_traffic_type"]["write"]["pending_count"] == 1
    assert fake.smembers("diff:pending_type:read") == set()
    assert fake.smembers("diff:pending_type:write") == {"promo-1"}


def test_redis_state_store_concurrent_pairing_exactly_once() -> None:
    store_mod = _load_module("diff_state_store_t02_concurrent", "diff-engine/state_store.py")
    fake = FakeRedis()
    store_a = store_mod.RedisStateStore(client=fake)
    store_b = store_mod.RedisStateStore(client=fake)

    num_requests = 60
    paired_results: list[tuple[str, dict[str, Any], dict[str, Any]]] = []
    results_lock = threading.Lock()
    errors: list[BaseException] = []

    def _run_pair(idx: int) -> None:
        req_id = f"concurrent-{idx}"
        traffic_type = "write" if idx % 3 == 0 else "read"
        barrier = threading.Barrier(2)

        def _send(store, role: str) -> None:
            try:
                payload = {"role": role, "req_id": req_id, "idx": idx}
                barrier.wait(timeout=5.0)
                pair = store.upsert_and_pair(
                    req_id=req_id,
                    role=role,
                    traffic_type=traffic_type,
                    payload=payload,
                    now=time.time(),
                    ttl_seconds=15.0,
                )
                if pair is not None:
                    store.record_result(
                        {
                            "request_id": req_id,
                            "traffic_type": traffic_type,
                            "verdict": store_mod.VERDICT_EXACT_MATCH,
                        }
                    )
                    with results_lock:
                        paired_results.append((req_id, pair[0], pair[1]))
            except BaseException as exc:  # pragma: no cover
                with results_lock:
                    errors.append(exc)

        t1 = threading.Thread(target=_send, args=(store_a, "primary"))
        t2 = threading.Thread(target=_send, args=(store_b, "candidate"))
        t1.start()
        t2.start()
        t1.join(timeout=5.0)
        t2.join(timeout=5.0)

    pair_threads = [threading.Thread(target=_run_pair, args=(i,)) for i in range(num_requests)]
    for t in pair_threads:
        t.start()
    for t in pair_threads:
        t.join(timeout=10.0)

    assert not errors
    assert len(paired_results) == num_requests
    seen_ids = {req_id for req_id, _, _ in paired_results}
    assert len(seen_ids) == num_requests
    for req_id, p_payload, c_payload in paired_results:
        assert p_payload["role"] == "primary" and p_payload["req_id"] == req_id
        assert c_payload["role"] == "candidate" and c_payload["req_id"] == req_id

    stats_a = store_a.get_stats()
    stats_b = store_b.get_stats()
    assert stats_a == stats_b
    assert stats_a["pending_count"] == 0
    assert stats_a["verdicts"][store_mod.VERDICT_EXACT_MATCH] == num_requests
    assert sum(stats_a["verdicts"].values()) == num_requests
    assert stats_a["total_primary"] + stats_a["total_write_primary"] == num_requests
    assert stats_a["total_candidate"] + stats_a["total_write_candidate"] == num_requests


def test_redis_state_store_results_mismatches_bounds_and_reset() -> None:
    store_mod = _load_module("diff_state_store_t02_results", "diff-engine/state_store.py")
    fake = FakeRedis()
    store = store_mod.RedisStateStore(client=fake, max_results=3)

    store.record_result({"request_id": "r-1", "traffic_type": "read", "verdict": "BUSINESS_MISMATCH"})
    store.record_result({"request_id": "w-1", "traffic_type": "write", "verdict": "EXACT_MATCH"})
    store.record_result({"request_id": "w-2", "traffic_type": "write", "verdict": "SHADOW_MISSING_OR_TIMEOUT"})
    store.record_result({"request_id": "r-2", "traffic_type": "read", "verdict": "EXACT_MATCH"})

    # Bounded to latest 3 in diff:results
    assert [r["request_id"] for r in store.get_results(limit=50)] == ["w-1", "w-2", "r-2"]
    assert [r["request_id"] for r in store.get_results(limit=50, traffic_type="write")] == ["w-1", "w-2"]
    assert [
        r["request_id"]
        for r in store.get_results(limit=50, traffic_type="write", verdict="SHADOW_MISSING_OR_TIMEOUT")
    ] == ["w-2"]
    assert [r["request_id"] for r in store.get_results(limit=1)] == ["r-2"]

    # Report tracks mismatches independently in diff:mismatches
    report = store.get_report(limit=10)
    assert report["mismatch_count"] == 2
    assert [m["request_id"] for m in report["mismatches"]] == ["r-1", "w-2"]
    assert report["summary"]["read"]["total_compared"] == 2
    assert report["summary"]["write"]["total_compared"] == 2

    # Seed pending & deadlines keys to verify reset clears all schema keys
    store.upsert_and_pair("pending-1", "primary", "read", {"role": "primary"}, now=1.0, ttl_seconds=15.0)
    fake.zadd("diff:deadlines", {"pending-1": 16.0})

    store.reset()
    assert fake.hgetall("diff:stats") == {}
    assert fake.lrange("diff:results", 0, -1) == []
    assert fake.lrange("diff:mismatches", 0, -1) == []
    assert fake.smembers("diff:pending_type:read") == set()
    assert fake.smembers("diff:pending_type:write") == set()
    assert fake.zcard("diff:deadlines") == 0
    assert list(fake.scan_iter(match="diff:pending:*")) == []
    assert store.get_stats()["pending_count"] == 0
    assert store.get_report(limit=50)["mismatch_count"] == 0


def test_two_diff_engine_instances_share_redis_cluster_stats_results_report_and_reset(
    tmp_path: Path, monkeypatch
) -> None:
    store_mod = _load_module("diff_state_store_t02_http", "diff-engine/state_store.py")
    fake = FakeRedis()

    monkeypatch.setenv("STATE_STORE_BACKEND", "memory")
    monkeypatch.setenv("REPORT_PATH", str(tmp_path / "diff-results.jsonl"))

    monkeypatch.setenv("DIFF_ENGINE_INSTANCE_ID", "inst-a")
    inst_a = _load_module("diff_engine_t02_inst_a", "diff-engine/app.py")
    inst_a.state_store = store_mod.RedisStateStore(client=fake)

    monkeypatch.setenv("DIFF_ENGINE_INSTANCE_ID", "inst-b")
    inst_b = _load_module("diff_engine_t02_inst_b", "diff-engine/app.py")
    inst_b.state_store = store_mod.RedisStateStore(client=fake)

    client_a = TestClient(inst_a.app)
    client_b = TestClient(inst_b.app)

    # Read exact match: Primary on inst_a, Candidate on inst_b
    inst_a._handle_kafka_message(
        "shadow-diff-primary",
        json.dumps(
            {
                "role": "primary",
                "request": {"uri": "/api/v1/orders/1", "headers": {"x-request-id": "req-r-ok"}},
                "response": {"status": 200, "body": json.dumps({"orderId": "1", "amount": 100})},
                "latency": 5.0,
            }
        ).encode("utf-8"),
    )
    assert client_b.get("/stats").json()["pending_count"] == 1

    inst_b._handle_kafka_message(
        "shadow-diff-candidate",
        json.dumps(
            {
                "role": "candidate",
                "request": {"uri": "/api/v1/orders/1", "headers": {"x-request-id": "req-r-ok"}},
                "response": {"status": 200, "body": json.dumps({"orderId": "1", "amount": 100})},
                "latency": 6.0,
            }
        ).encode("utf-8"),
    )

    # Write mismatch: Candidate on inst_b, Primary on inst_a
    inst_b._handle_kafka_message(
        "shadow-diff-write-candidate",
        json.dumps(
            {
                "role": "candidate",
                "event_type": "write_replay",
                "request": {"uri": "/api/v1/orders", "headers": {"x-request-id": "req-w-bad"}},
                "response": {"status": 200, "body": json.dumps({"orderId": "9", "amount": 999})},
                "db_row": {"order_id": "9", "amount": 999},
                "side_effects": [],
                "latency": 10.0,
            }
        ).encode("utf-8"),
    )
    inst_a._handle_kafka_message(
        "shadow-diff-write-primary",
        json.dumps(
            {
                "role": "primary",
                "event_type": "write_replay",
                "request": {"uri": "/legacy/api/orders", "headers": {"x-request-id": "req-w-bad"}},
                "response": {"status": 200, "body": json.dumps({"orderId": "9", "amount": 500})},
                "db_row": {"order_id": "9", "amount": 500},
                "side_effects": [],
                "latency": 12.0,
            }
        ).encode("utf-8"),
    )

    # Both instances return identical cluster-consistent views
    stats_a = client_a.get("/stats").json()
    stats_b = client_b.get("/stats").json()
    assert stats_a == stats_b
    assert stats_a["pending_count"] == 0
    assert stats_a["verdicts"]["EXACT_MATCH"] == 1
    assert stats_a["verdicts"]["BUSINESS_MISMATCH"] == 1
    assert stats_a["by_traffic_type"]["read"]["total_compared"] == 1
    assert stats_a["by_traffic_type"]["write"]["total_compared"] == 1

    assert client_a.get("/results").json() == client_b.get("/results").json()
    assert client_a.get("/results?traffic_type=write&verdict=BUSINESS_MISMATCH").json()["count"] == 1
    report_a = client_a.get("/report").json()
    report_b = client_b.get("/report").json()
    assert report_a == report_b
    assert report_a["mismatch_count"] == 1
    assert report_a["mismatches"][0]["request_id"] == "req-w-bad"

    # Reset on inst_b clears state visible from inst_a
    assert client_b.post("/reset").status_code == 200
    assert client_a.get("/stats").json()["verdicts"]["EXACT_MATCH"] == 0
    assert client_a.get("/stats").json()["verdicts"]["BUSINESS_MISMATCH"] == 0
    assert client_a.get("/results").json()["count"] == 0
    assert client_a.get("/report").json()["mismatch_count"] == 0


def test_per_instance_jsonl_report_separation_and_backward_compatibility(
    tmp_path: Path, monkeypatch
) -> None:
    base_report = tmp_path / "diff-results.jsonl"
    monkeypatch.setenv("REPORT_PATH", str(base_report))
    monkeypatch.setenv("STATE_STORE_BACKEND", "memory")

    # 1. Explicit DIFF_ENGINE_INSTANCE_ID separates report files per instance
    monkeypatch.setenv("DIFF_ENGINE_INSTANCE_ID", "engine-1")
    mod_1 = _load_module("diff_engine_t02_report_1", "diff-engine/app.py")

    monkeypatch.setenv("DIFF_ENGINE_INSTANCE_ID", "engine-2")
    mod_2 = _load_module("diff_engine_t02_report_2", "diff-engine/app.py")

    assert mod_1.REPORT_PATH != mod_2.REPORT_PATH
    assert Path(mod_1.REPORT_PATH).name == "diff-results-engine-1.jsonl"
    assert Path(mod_2.REPORT_PATH).name == "diff-results-engine-2.jsonl"

    mod_1._record_result({"request_id": "from-1", "traffic_type": "read", "verdict": "EXACT_MATCH"})
    mod_2._record_result({"request_id": "from-2", "traffic_type": "read", "verdict": "EXACT_MATCH"})

    lines_1 = [json.loads(line) for line in Path(mod_1.REPORT_PATH).read_text(encoding="utf-8").splitlines()]
    lines_2 = [json.loads(line) for line in Path(mod_2.REPORT_PATH).read_text(encoding="utf-8").splitlines()]
    assert [row["request_id"] for row in lines_1] == ["from-1"]
    assert [row["request_id"] for row in lines_2] == ["from-2"]
    assert not base_report.exists()

    # 2. Backward compatibility: single-instance memory backend with explicit REPORT_PATH and no INSTANCE_ID
    monkeypatch.delenv("DIFF_ENGINE_INSTANCE_ID", raising=False)
    monkeypatch.delenv("INSTANCE_ID", raising=False)
    mod_legacy = _load_module("diff_engine_t02_report_legacy", "diff-engine/app.py")
    assert Path(mod_legacy.REPORT_PATH) == base_report

    # 3. Redis mode without explicit DIFF_ENGINE_INSTANCE_ID defaults to hostname separation
    import socket

    fake = FakeRedis()
    store_mod = _load_module("diff_state_store_t02_host", "diff-engine/state_store.py")
    monkeypatch.setenv("STATE_STORE_BACKEND", "redis")
    monkeypatch.setattr(socket, "gethostname", lambda: "diff-pod-7f9b")
    monkeypatch.setattr(store_mod.redis.Redis, "from_url", staticmethod(lambda *a, **kw: fake))
    monkeypatch.setitem(sys.modules, "state_store", store_mod)
    mod_redis_host = _load_module("diff_engine_t02_report_redis_host", "diff-engine/app.py")
    assert mod_redis_host.INSTANCE_ID == "diff-pod-7f9b"
    assert Path(mod_redis_host.REPORT_PATH).name == "diff-results-diff-pod-7f9b.jsonl"
