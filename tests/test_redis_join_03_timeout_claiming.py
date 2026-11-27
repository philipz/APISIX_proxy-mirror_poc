"""Tests for Redis Join Scaling Ticket 03: Cross-Instance Timeout Claiming via Redis Sorted Set."""

import importlib.util
import json
from pathlib import Path
import sys
import threading
import time
from typing import Any

from fastapi.testclient import TestClient
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
_TESTS_DIR = str(Path(__file__).resolve().parent)
if _TESTS_DIR not in sys.path:
    sys.path.insert(0, _TESTS_DIR)

from test_redis_join_02_redis_store import FakeRedis, _assert_valid_lua_syntax  # noqa: E402


def _load_module(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, REPO_ROOT / rel_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_upsert_and_pair_registers_deadline_and_removes_on_pair() -> None:
    store_mod = _load_module("diff_state_store_t03_deadlines", "diff-engine/state_store.py")
    fake = FakeRedis()
    store = store_mod.RedisStateStore(client=fake)

    p_read = {"role": "primary", "request": {"uri": "/api/v1/orders/1"}}
    c_read = {"role": "candidate", "request": {"uri": "/api/v1/orders/1"}}

    # First arrival registers deadline = first_seen + ttl_seconds in diff:deadlines
    assert store.upsert_and_pair("r-1", "primary", "read", p_read, now=100.0, ttl_seconds=15.0) is None
    assert fake.zscore("diff:deadlines", "r-1") == pytest.approx(115.0)
    assert fake.smembers("diff:pending_type:read") == {"r-1"}

    # Duplicate/promoted upsert before pairing must NOT extend the original deadline
    assert store.upsert_and_pair("r-1", "primary", "write", p_read, now=105.0, ttl_seconds=15.0) is None
    assert fake.zscore("diff:deadlines", "r-1") == pytest.approx(115.0)
    assert fake.smembers("diff:pending_type:read") == set()
    assert fake.smembers("diff:pending_type:write") == {"r-1"}

    # Pairing removes request_id from diff:deadlines and diff:pending_type:*
    pair = store.upsert_and_pair("r-1", "candidate", "write", c_read, now=106.0, ttl_seconds=15.0)
    assert pair == (p_read, c_read)
    assert fake.zscore("diff:deadlines", "r-1") is None
    assert fake.zcard("diff:deadlines") == 0
    assert fake.smembers("diff:pending_type:read") == set()
    assert fake.smembers("diff:pending_type:write") == set()


def test_claim_expired_lua_contract_batch_limit_and_cleanup() -> None:
    store_mod = _load_module("diff_state_store_t03_claim", "diff-engine/state_store.py")
    fake = FakeRedis()
    store = store_mod.RedisStateStore(client=fake)

    # Lua scripts must pass syntax validation and remain single-key (Cluster hash-slot safe)
    claim_lua = store_mod.CLAIM_EXPIRED_LUA
    pop_lua = store_mod.POP_PENDING_LUA
    _assert_valid_lua_syntax(claim_lua)
    _assert_valid_lua_syntax(pop_lua)
    assert "KEYS[1]" in claim_lua and "KEYS[2]" not in claim_lua
    assert "ZRANGEBYSCORE" in claim_lua and "ZREM" in claim_lua
    assert "KEYS[1]" in pop_lua and "KEYS[2]" not in pop_lua

    p1 = {"role": "primary", "request": {"uri": "/api/v1/orders/1"}}
    p2 = {"role": "candidate", "event_type": "write_replay", "request": {"uri": "/api/v1/orders"}}
    p3 = {"role": "primary", "request": {"uri": "/api/v1/orders/3"}}

    store.upsert_and_pair("exp-1", "primary", "read", p1, now=10.0, ttl_seconds=15.0)
    store.upsert_and_pair("exp-2", "candidate", "write", p2, now=12.0, ttl_seconds=15.0)
    store.upsert_and_pair("fresh-3", "primary", "read", p3, now=25.0, ttl_seconds=15.0)

    # Seed an orphan deadline entry whose pending hash was already removed/expired
    fake.zadd("diff:deadlines", {"orphan-0": 20.0})
    fake.sadd("diff:pending_type:read", "orphan-0")

    # At now=30.0: orphan-0 (20.0), exp-1 (25.0), exp-2 (27.0) are expired; fresh-3 (40.0) is not.
    # With batch_size=2, orphan-0 and exp-1 are popped from diff:deadlines; only exp-1 has pending data.
    batch1 = store.claim_expired(now=30.0, ttl_seconds=15.0, batch_size=2)
    assert len(batch1) == 1
    assert batch1[0]["request_id"] == "exp-1"
    assert batch1[0]["primary"] == p1
    assert batch1[0]["candidate"] is None
    assert batch1[0]["traffic_type"] == "read"
    assert batch1[0]["first_seen"] == pytest.approx(10.0)
    assert fake.hgetall("diff:pending:exp-1") == {}
    assert fake.zscore("diff:deadlines", "exp-1") is None
    assert "exp-1" not in fake.smembers("diff:pending_type:read")
    assert "orphan-0" not in fake.smembers("diff:pending_type:read")
    assert fake.zscore("diff:deadlines", "orphan-0") is None

    # Next batch claims exp-2; fresh-3 remains untouched
    batch2 = store.claim_expired(now=30.0, ttl_seconds=15.0, batch_size=10)
    assert len(batch2) == 1
    assert batch2[0]["request_id"] == "exp-2"
    assert batch2[0]["primary"] is None
    assert batch2[0]["candidate"] == p2
    assert batch2[0]["traffic_type"] == "write"
    assert batch2[0]["first_seen"] == pytest.approx(12.0)
    assert fake.hgetall("diff:pending:exp-2") == {}
    assert fake.smembers("diff:pending_type:write") == set()

    # No more expired entries at now=30.0; fresh-3 is still pending
    assert store.claim_expired(now=30.0, ttl_seconds=15.0, batch_size=10) == []
    assert fake.zscore("diff:deadlines", "fresh-3") == pytest.approx(40.0)
    assert fake.smembers("diff:pending_type:read") == {"fresh-3"}
    assert store.get_stats()["pending_count"] == 1


def test_cross_instance_timeout_emits_verdict_with_uri_traffic_type_reason_and_cluster_stats(
    tmp_path: Path, monkeypatch
) -> None:
    store_mod = _load_module("diff_state_store_t03_e2e", "diff-engine/state_store.py")
    fake = FakeRedis()

    monkeypatch.setenv("STATE_STORE_BACKEND", "memory")
    monkeypatch.setenv("JOIN_TTL_SECONDS", "10")
    monkeypatch.setenv("REPORT_PATH", str(tmp_path / "diff-results.jsonl"))

    monkeypatch.setenv("DIFF_ENGINE_INSTANCE_ID", "inst-a")
    inst_a = _load_module("diff_engine_t03_inst_a", "diff-engine/app.py")
    inst_a.state_store = store_mod.RedisStateStore(client=fake)

    monkeypatch.setenv("DIFF_ENGINE_INSTANCE_ID", "inst-b")
    inst_b = _load_module("diff_engine_t03_inst_b", "diff-engine/app.py")
    inst_b.state_store = store_mod.RedisStateStore(client=fake)

    client_a = TestClient(inst_a.app)
    client_b = TestClient(inst_b.app)

    current_time = [1000.0]
    monkeypatch.setattr(inst_a.time, "time", lambda: current_time[0])
    monkeypatch.setattr(inst_b.time, "time", lambda: current_time[0])

    # 1. Read request: only Primary arrives on inst_a
    inst_a._handle_kafka_message(
        "shadow-diff-primary",
        json.dumps(
            {
                "role": "primary",
                "request": {
                    "uri": "/legacy/order/detail.jsp?id=101",
                    "headers": {"x-request-id": "timeout-read-1"},
                },
                "response": {"status": 200, "body": "<html>ok</html>"},
                "latency": 5.0,
            }
        ).encode("utf-8"),
    )

    # 2. Write request: only Candidate arrives on inst_b
    inst_b._handle_kafka_message(
        "shadow-diff-write-candidate",
        json.dumps(
            {
                "role": "candidate",
                "event_type": "write_replay",
                "request": {
                    "uri": "/api/v1/orders",
                    "headers": {"x-request-id": "timeout-write-1"},
                },
                "response": {"status": 201, "body": json.dumps({"orderId": "202"})},
                "db_row": {"order_id": "202"},
                "side_effects": [],
                "latency": 8.0,
            }
        ).encode("utf-8"),
    )

    # 3. Before TTL expires, flushing on either instance emits nothing
    current_time[0] = 1005.0
    inst_a._flush_expired_pending()
    inst_b._flush_expired_pending()
    assert client_a.get("/stats").json()["pending_count"] == 2
    assert client_b.get("/stats").json()["verdicts"]["SHADOW_MISSING_OR_TIMEOUT"] == 0

    # 4. After TTL expires, inst_b flushes and claims both (including the one ingested by inst_a)
    current_time[0] = 1011.0
    inst_b._flush_expired_pending()
    # Second flush on inst_a must NOT duplicate any timeout
    inst_a._flush_expired_pending()

    stats_a = client_a.get("/stats").json()
    stats_b = client_b.get("/stats").json()
    assert stats_a == stats_b
    assert stats_a["pending_count"] == 0
    assert stats_a["verdicts"]["SHADOW_MISSING_OR_TIMEOUT"] == 2
    assert stats_a["by_traffic_type"]["read"]["verdicts"]["SHADOW_MISSING_OR_TIMEOUT"] == 1
    assert stats_a["by_traffic_type"]["write"]["verdicts"]["SHADOW_MISSING_OR_TIMEOUT"] == 1
    assert stats_a["by_traffic_type"]["read"]["pending_count"] == 0
    assert stats_a["by_traffic_type"]["write"]["pending_count"] == 0

    report_a = client_a.get("/report").json()
    report_b = client_b.get("/report").json()
    assert report_a == report_b
    assert report_a["mismatch_count"] == 2

    by_id = {item["request_id"]: item for item in report_a["mismatches"]}
    assert set(by_id.keys()) == {"timeout-read-1", "timeout-write-1"}

    read_item = by_id["timeout-read-1"]
    assert read_item["uri"] == "/legacy/order/detail.jsp?id=101"
    assert read_item["traffic_type"] == "read"
    assert read_item["verdict"] == "SHADOW_MISSING_OR_TIMEOUT"
    assert read_item["reason"] == "candidate_missing_within_ttl"

    write_item = by_id["timeout-write-1"]
    assert write_item["uri"] == "/api/v1/orders"
    assert write_item["traffic_type"] == "write"
    assert write_item["verdict"] == "SHADOW_MISSING_OR_TIMEOUT"
    assert write_item["reason"] == "primary_missing_within_ttl"

    # Filtered /results reflects both timeouts consistently across instances
    res_write = client_a.get("/results?traffic_type=write&verdict=SHADOW_MISSING_OR_TIMEOUT").json()
    assert res_write["count"] == 1
    assert res_write["results"][0]["request_id"] == "timeout-write-1"


def test_concurrent_multi_instance_claim_expired_strictly_once_and_preserves_unexpired() -> None:
    store_mod = _load_module("diff_state_store_t03_concurrent", "diff-engine/state_store.py")
    fake = FakeRedis()
    num_instances = 6
    stores = [store_mod.RedisStateStore(client=fake) for _ in range(num_instances)]

    num_expired = 80
    num_unexpired = 20
    ttl_seconds = 15.0

    expected_expired_ids: set[str] = set()
    expected_unexpired_ids: set[str] = set()

    for idx in range(num_expired):
        req_id = f"expired-{idx}"
        role = "primary" if idx % 2 == 0 else "candidate"
        traffic_type = "write" if idx % 3 == 0 else "read"
        stores[idx % num_instances].upsert_and_pair(
            req_id=req_id,
            role=role,
            traffic_type=traffic_type,
            payload={"role": role, "request": {"uri": f"/api/v1/orders/{idx}"}},
            now=100.0 + (idx % 5),
            ttl_seconds=ttl_seconds,
        )
        expected_expired_ids.add(req_id)

    for idx in range(num_unexpired):
        req_id = f"fresh-{idx}"
        role = "primary" if idx % 2 == 0 else "candidate"
        traffic_type = "write" if idx % 2 == 1 else "read"
        stores[idx % num_instances].upsert_and_pair(
            req_id=req_id,
            role=role,
            traffic_type=traffic_type,
            payload={"role": role, "request": {"uri": f"/api/v1/fresh/{idx}"}},
            now=125.0,
            ttl_seconds=ttl_seconds,
        )
        expected_unexpired_ids.add(req_id)

    # At scan_now=130.0: expired-* deadlines are 115..119 (<= 130), fresh-* deadlines are 140 (> 130).
    scan_now = 130.0
    barrier = threading.Barrier(num_instances)
    claimed_entries: list[dict[str, Any]] = []
    claimed_lock = threading.Lock()
    errors: list[BaseException] = []

    def _worker(store) -> None:
        try:
            barrier.wait(timeout=5.0)
            while True:
                batch = store.claim_expired(now=scan_now, ttl_seconds=ttl_seconds, batch_size=7)
                if not batch:
                    break
                for entry in batch:
                    store.record_result(
                        {
                            "request_id": entry["request_id"],
                            "uri": (entry.get("primary") or entry.get("candidate") or {})
                            .get("request", {})
                            .get("uri", ""),
                            "traffic_type": entry["traffic_type"],
                            "verdict": store_mod.VERDICT_SHADOW_MISSING,
                            "reason": (
                                "candidate_missing_within_ttl"
                                if entry.get("primary") is not None
                                else "primary_missing_within_ttl"
                            ),
                            "timestamp": scan_now,
                        }
                    )
                with claimed_lock:
                    claimed_entries.extend(batch)
        except BaseException as exc:  # pragma: no cover
            with claimed_lock:
                errors.append(exc)

    threads = [threading.Thread(target=_worker, args=(store,)) for store in stores]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10.0)

    assert not errors
    assert len(claimed_entries) == num_expired
    claimed_ids = [entry["request_id"] for entry in claimed_entries]
    assert len(set(claimed_ids)) == num_expired
    assert set(claimed_ids) == expected_expired_ids
    assert set(claimed_ids).isdisjoint(expected_unexpired_ids)

    # Unexpired items must remain intact in diff:deadlines, diff:pending:*, and diff:pending_type:*
    assert fake.zcard("diff:deadlines") == num_unexpired
    for fresh_id in expected_unexpired_ids:
        assert fake.zscore("diff:deadlines", fresh_id) == pytest.approx(140.0)
        assert fake.hgetall(f"diff:pending:{fresh_id}") != {}

    # All instances observe identical cluster stats and report
    stats = stores[0].get_stats()
    for store in stores[1:]:
        assert store.get_stats() == stats
    assert stats["pending_count"] == num_unexpired
    assert stats["verdicts"][store_mod.VERDICT_SHADOW_MISSING] == num_expired
    assert stores[0].get_report(limit=200)["mismatch_count"] == num_expired
