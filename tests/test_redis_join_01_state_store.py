"""Tests for Redis Join Scaling Ticket 01: Diff Engine State Store Abstraction."""

import importlib.util
import json
from pathlib import Path
import sys

from fastapi.testclient import TestClient
import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent


def _load_module(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, REPO_ROOT / rel_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_create_state_store_defaults_to_memory_and_rejects_unknown_backend(monkeypatch) -> None:
    store_mod = _load_module("diff_state_store_factory", "diff-engine/state_store.py")

    monkeypatch.delenv("STATE_STORE_BACKEND", raising=False)
    default_store = store_mod.create_state_store()
    assert isinstance(default_store, store_mod.InMemoryStateStore)
    assert isinstance(default_store, store_mod.DiffStateStore)

    monkeypatch.setenv("STATE_STORE_BACKEND", "MEMORY")
    explicit_store = store_mod.create_state_store()
    assert isinstance(explicit_store, store_mod.InMemoryStateStore)

    monkeypatch.setenv("STATE_STORE_BACKEND", "unsupported-backend")
    with pytest.raises(ValueError, match="STATE_STORE_BACKEND"):
        store_mod.create_state_store()


def test_in_memory_state_store_pairing_both_orders_and_traffic_types() -> None:
    store_mod = _load_module("diff_state_store_pair", "diff-engine/state_store.py")
    store = store_mod.InMemoryStateStore()

    p_read = {"role": "primary", "request": {"uri": "/api/v1/orders/1"}}
    c_read = {"role": "candidate", "request": {"uri": "/api/v1/orders/1"}}
    p_write = {"role": "primary", "event_type": "write_replay", "request": {"uri": "/legacy/api/orders"}}
    c_write = {"role": "candidate", "event_type": "write_replay", "request": {"uri": "/api/v1/orders"}}

    # Read: primary arrives first, then candidate
    assert store.upsert_and_pair("r-1", "primary", "read", p_read, now=100.0, ttl_seconds=15.0) is None
    stats_mid = store.get_stats()
    assert stats_mid["total_primary"] == 1
    assert stats_mid["total_candidate"] == 0
    assert stats_mid["pending_count"] == 1
    assert stats_mid["by_traffic_type"]["read"]["pending_count"] == 1
    assert stats_mid["by_traffic_type"]["write"]["pending_count"] == 0

    paired_read = store.upsert_and_pair("r-1", "candidate", "read", c_read, now=101.0, ttl_seconds=15.0)
    assert paired_read == (p_read, c_read)

    # Write: candidate arrives first, then primary
    assert store.upsert_and_pair("w-1", "candidate", "write", c_write, now=102.0, ttl_seconds=15.0) is None
    stats_write_mid = store.get_stats()
    assert stats_write_mid["total_write_candidate"] == 1
    assert stats_write_mid["pending_count"] == 1
    assert stats_write_mid["by_traffic_type"]["write"]["pending_count"] == 1

    paired_write = store.upsert_and_pair("w-1", "primary", "write", p_write, now=103.0, ttl_seconds=15.0)
    assert paired_write == (p_write, c_write)

    stats_done = store.get_stats()
    assert stats_done["total_primary"] == 1
    assert stats_done["total_candidate"] == 1
    assert stats_done["total_write_primary"] == 1
    assert stats_done["total_write_candidate"] == 1
    assert stats_done["pending_count"] == 0
    assert stats_done["by_traffic_type"]["read"]["pending_count"] == 0
    assert stats_done["by_traffic_type"]["write"]["pending_count"] == 0


def test_in_memory_state_store_claim_expired_respects_ttl_and_batch_size() -> None:
    store_mod = _load_module("diff_state_store_expire", "diff-engine/state_store.py")
    store = store_mod.InMemoryStateStore()

    p1 = {"role": "primary", "request": {"uri": "/api/v1/orders/1"}}
    p2 = {"role": "primary", "request": {"uri": "/legacy/api/orders"}}
    p3 = {"role": "candidate", "request": {"uri": "/api/v1/orders/3"}}

    store.upsert_and_pair("exp-1", "primary", "read", p1, now=10.0, ttl_seconds=15.0)
    store.upsert_and_pair("exp-2", "primary", "write", p2, now=12.0, ttl_seconds=15.0)
    store.upsert_and_pair("fresh-3", "candidate", "read", p3, now=25.0, ttl_seconds=15.0)

    # At now=30.0 with ttl=15.0, exp-1 and exp-2 are expired, fresh-3 is not.
    batch1 = store.claim_expired(now=30.0, ttl_seconds=15.0, batch_size=1)
    assert len(batch1) == 1
    assert batch1[0]["request_id"] == "exp-1"
    assert batch1[0]["traffic_type"] == "read"
    assert batch1[0]["primary"] == p1
    assert batch1[0]["candidate"] is None

    batch2 = store.claim_expired(now=30.0, ttl_seconds=15.0, batch_size=10)
    assert len(batch2) == 1
    assert batch2[0]["request_id"] == "exp-2"
    assert batch2[0]["traffic_type"] == "write"
    assert batch2[0]["primary"] == p2
    assert batch2[0]["candidate"] is None

    # No more expired entries at now=30.0; fresh-3 remains pending
    assert store.claim_expired(now=30.0, ttl_seconds=15.0, batch_size=10) == []
    assert store.get_stats()["pending_count"] == 1


def test_in_memory_state_store_results_mismatches_bounds_and_reset() -> None:
    store_mod = _load_module("diff_state_store_results", "diff-engine/state_store.py")
    store = store_mod.InMemoryStateStore(max_results=3)

    store.record_result({"request_id": "r-1", "traffic_type": "read", "verdict": "BUSINESS_MISMATCH"})
    store.record_result({"request_id": "w-1", "traffic_type": "write", "verdict": "EXACT_MATCH"})
    store.record_result({"request_id": "w-2", "traffic_type": "write", "verdict": "SHADOW_MISSING_OR_TIMEOUT"})
    store.record_result({"request_id": "r-2", "traffic_type": "read", "verdict": "EXACT_MATCH"})

    # Results bounded to latest 3
    all_results = store.get_results(limit=50)
    assert [r["request_id"] for r in all_results] == ["w-1", "w-2", "r-2"]

    # Filters and limit
    write_results = store.get_results(limit=50, traffic_type="write")
    assert [r["request_id"] for r in write_results] == ["w-1", "w-2"]
    write_timeout = store.get_results(limit=50, traffic_type="write", verdict="SHADOW_MISSING_OR_TIMEOUT")
    assert [r["request_id"] for r in write_timeout] == ["w-2"]
    limited = store.get_results(limit=1)
    assert [r["request_id"] for r in limited] == ["r-2"]

    # Report tracks mismatches independently of exact matches pushing results out
    report = store.get_report(limit=10)
    assert report["mismatch_count"] == 2
    assert [m["request_id"] for m in report["mismatches"]] == ["r-1", "w-2"]
    assert report["summary"]["read"]["total_compared"] == 2
    assert report["summary"]["write"]["total_compared"] == 2

    # Reset clears everything
    store.reset()
    stats = store.get_stats()
    assert stats["pending_count"] == 0
    assert stats["verdicts"] == {
        "EXACT_MATCH": 0,
        "NOISE_ONLY_DIFF": 0,
        "BUSINESS_MISMATCH": 0,
        "SHADOW_MISSING_OR_TIMEOUT": 0,
    }
    assert store.get_results(limit=50) == []
    assert store.get_report(limit=50)["mismatch_count"] == 0


def test_diff_engine_uses_state_store_without_scattered_globals(tmp_path: Path, monkeypatch) -> None:
    report_path = tmp_path / "diff-results.jsonl"
    monkeypatch.setenv("REPORT_PATH", str(report_path))
    monkeypatch.setenv("STATE_STORE_BACKEND", "memory")

    diff_mod = _load_module("diff_engine_state_store_integration", "diff-engine/app.py")

    # Module should delegate state to state_store instead of scattered globals
    assert hasattr(diff_mod, "state_store")
    assert not hasattr(diff_mod, "_pending")
    assert not hasattr(diff_mod, "_results")
    assert not hasattr(diff_mod, "_stats")

    client = TestClient(diff_mod.app)
    assert client.post("/reset").status_code == 200

    p_msg = json.dumps(
        {
            "role": "primary",
            "request": {"uri": "/api/v1/orders/42", "headers": {"x-request-id": "req-ss-1"}},
            "response": {"status": 200, "body": json.dumps({"orderId": "42", "amount": 500})},
            "latency": 5.0,
        }
    ).encode("utf-8")
    c_msg = json.dumps(
        {
            "role": "candidate",
            "request": {"uri": "/api/v1/orders/42", "headers": {"x-request-id": "req-ss-1"}},
            "response": {"status": 200, "body": json.dumps({"orderId": "42", "amount": 500})},
            "latency": 6.0,
        }
    ).encode("utf-8")

    diff_mod._handle_kafka_message("shadow-diff-primary", p_msg)
    assert client.get("/stats").json()["pending_count"] == 1

    diff_mod._handle_kafka_message("shadow-diff-candidate", c_msg)
    stats = client.get("/stats").json()
    assert stats["pending_count"] == 0
    assert stats["verdicts"]["EXACT_MATCH"] == 1
    assert stats["by_traffic_type"]["read"]["total_compared"] == 1


def test_diff_engine_reads_kafka_group_id_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    diff_engine_dir = str(REPO_ROOT / "diff-engine")
    if diff_engine_dir not in sys.path:
        sys.path.insert(0, diff_engine_dir)

    monkeypatch.setenv("STATE_STORE_BACKEND", "memory")
    monkeypatch.setenv("KAFKA_GROUP_ID", "custom-diff-group")
    app_module = _load_module("diff_engine_kafka_group_id_cfg", "diff-engine/app.py")
    try:
        assert app_module.KAFKA_GROUP_ID == "custom-diff-group"
    finally:
        sys.modules.pop("diff_engine_kafka_group_id_cfg", None)
