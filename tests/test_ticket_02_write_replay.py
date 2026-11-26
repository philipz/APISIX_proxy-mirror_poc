"""Tests for Ticket 02: Shadow DB, Baseline Init, Write Replay Worker, and Write Diff Engine."""

import importlib.util
from pathlib import Path
import sqlite3
import sys

from fastapi.testclient import TestClient

REPO_ROOT = Path(__file__).resolve().parent.parent


def _load_module(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, REPO_ROOT / rel_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_baseline_init_resets_primary_and_shadow_db_identically(tmp_path: Path) -> None:
    init_mod = _load_module("init_shadow_db", "scripts/init_shadow_db.py")
    primary_db = tmp_path / "primary.db"
    shadow_db = tmp_path / "shadow.db"

    # Pre-populate dirty data to verify reset clears old state
    with sqlite3.connect(primary_db) as conn:
        conn.execute("CREATE TABLE orders (order_id TEXT PRIMARY KEY, status TEXT)")
        conn.execute("INSERT INTO orders VALUES ('dirty-1', 'OLD')")
    with sqlite3.connect(shadow_db) as conn:
        conn.execute("CREATE TABLE orders (order_id TEXT PRIMARY KEY, status TEXT)")
        conn.execute("INSERT INTO orders VALUES ('dirty-2', 'OLD')")

    init_mod.reset_both_dbs(str(primary_db), str(shadow_db))

    with sqlite3.connect(primary_db) as p_conn, sqlite3.connect(shadow_db) as s_conn:
        p_rows = p_conn.execute("SELECT order_id, customer_name, amount, tax, total, status, items_json FROM orders ORDER BY order_id").fetchall()
        s_rows = s_conn.execute("SELECT order_id, customer_name, amount, tax, total, status, items_json FROM orders ORDER BY order_id").fetchall()

    assert len(p_rows) >= 1
    assert p_rows == s_rows
    assert all(row[0] not in ("dirty-1", "dirty-2") for row in p_rows)


def test_mock_legacy_jsp_persists_post_and_put_and_preserves_get(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "primary.db"
    monkeypatch.setenv("PRIMARY_DB_PATH", str(db_path))
    legacy_mod = _load_module("mock_legacy_jsp_app", "mock-legacy-jsp/app.py")
    client = TestClient(legacy_mod.app)

    # Preserve existing GET behavior
    get_resp = client.get("/legacy/api/orders/1001", headers={"X-Request-Id": "req-get-1"})
    assert get_resp.status_code == 200
    assert get_resp.json()["total"] == 1050
    assert get_resp.headers["x-primary-req-id"] == "req-get-1"

    # POST creates order in Primary DB
    post_resp = client.post(
        "/legacy/api/orders/5001",
        json={"customerName": "Alice", "amount": 2000, "tax": 100, "total": 2100, "status": "CREATED"},
    )
    assert post_resp.status_code == 200
    assert post_resp.json()["ok"] is True

    # PUT updates order in Primary DB
    put_resp = client.put(
        "/legacy/api/orders/5001",
        json={"customerName": "Alice", "amount": 2500, "tax": 125, "total": 2625, "status": "PAID"},
    )
    assert put_resp.status_code == 200

    with sqlite3.connect(db_path) as conn:
        row = conn.execute(
            "SELECT order_id, customer_name, amount, tax, total, status FROM orders WHERE order_id = ?",
            ("5001",),
        ).fetchone()
    assert row == ("5001", "Alice", 2500, 125, 2625, "PAID")


def test_mock_springboot_write_replay_header_and_mismatch_mode(tmp_path: Path, monkeypatch) -> None:
    db_path = tmp_path / "shadow.db"
    monkeypatch.setenv("SHADOW_DB_PATH", str(db_path))
    sb_mod = _load_module("mock_springboot_app", "mock-springboot/app.py")
    client = TestClient(sb_mod.app)

    client.post("/_mock/reset")

    # Replay worker request should NOT increment write_requests
    r1 = client.post(
        "/api/v1/orders/5001",
        headers={"X-Replay-Worker": "true", "X-Request-Id": "req-w-1"},
        json={"customerName": "Alice", "amount": 2000, "tax": 100, "total": 2100, "status": "CREATED"},
    )
    assert r1.status_code == 200
    stats = client.get("/_mock/stats").json()
    assert stats["write_requests"] == 0

    # Non-worker unexpected write MUST still increment write_requests
    r2 = client.post("/api/v1/orders/5002", json={"qty": 1})
    assert r2.status_code == 200
    assert client.get("/_mock/stats").json()["write_requests"] == 1

    # Mismatch mode produces deterministic difference in response & Shadow DB
    client.post("/_mock/behavior", json={"mode": "mismatch"})
    r3 = client.put(
        "/api/v1/orders/5001",
        headers={"X-Replay-Worker": "true", "X-Request-Id": "req-w-2"},
        json={"customerName": "Alice", "amount": 2500, "tax": 125, "total": 2625, "status": "PAID"},
    )
    assert r3.status_code == 200
    assert r3.json()["total"] != 2625

    with sqlite3.connect(db_path) as conn:
        row = conn.execute("SELECT total, status FROM orders WHERE order_id = ?", ("5001",)).fetchone()
    assert row[0] != 2625


def test_write_replay_worker_replays_to_candidate_queries_both_dbs_and_publishes(tmp_path: Path, monkeypatch) -> None:
    import json
    import httpx

    primary_db = tmp_path / "primary.db"
    shadow_db = tmp_path / "shadow.db"
    monkeypatch.setenv("PRIMARY_DB_PATH", str(primary_db))
    monkeypatch.setenv("SHADOW_DB_PATH", str(shadow_db))

    legacy_mod = _load_module("mock_legacy_jsp_app_w", "mock-legacy-jsp/app.py")
    sb_mod = _load_module("mock_springboot_app_w", "mock-springboot/app.py")
    worker_mod = _load_module("write_replay_worker", "write-replay-worker/worker.py")

    primary_client = TestClient(legacy_mod.app)
    sb_client = TestClient(sb_mod.app)
    sb_client.post("/_mock/reset")

    # Simulate Primary having already processed POST /legacy/api/orders/6001
    order_body = {"customerName": "Bob", "amount": 3000, "tax": 150, "total": 3150, "status": "CREATED"}
    p_resp = primary_client.post("/legacy/api/orders/6001", json=order_body)
    assert p_resp.status_code == 200

    published: list[tuple[str, dict]] = []

    def fake_publish(topic: str, message: dict) -> None:
        published.append((topic, message))

    def fake_http_replay(method: str, url: str, headers: dict, body: bytes) -> tuple[int, str]:
        assert url == "http://mock-springboot:8080/api/v1/orders/6001"
        assert headers.get("X-Request-Id") == "req-replay-6001"
        assert headers.get("X-Replay-Worker") == "true"
        r = sb_client.request(method, "/api/v1/orders/6001", headers=headers, content=body)
        return r.status_code, r.text

    worker = worker_mod.WriteReplayWorker(
        primary_db_path=str(primary_db),
        shadow_db_path=str(shadow_db),
        candidate_base_url="http://mock-springboot:8080",
        publish_fn=fake_publish,
        http_replay_fn=fake_http_replay,
    )

    recorded_event = json.dumps(
        {
            "role": "primary",
            "request": {
                "method": "POST",
                "uri": "/legacy/api/orders/6001",
                "headers": {"x-request-id": "req-replay-6001", "content-type": "application/json"},
                "body": json.dumps(order_body),
            },
            "response": {
                "status": p_resp.status_code,
                "body": p_resp.text,
            },
        }
    ).encode("utf-8")

    worker.process_record(recorded_event)

    # Candidate received replay with X-Replay-Worker: true, so unexpected write_requests stays 0
    assert sb_client.get("/_mock/stats").json()["write_requests"] == 0
    assert sb_client.get("/_mock/stats").json()["replayed_write_requests"] == 1

    # Both topics received snapshots with db_row and X-Request-Id
    assert [t for t, _ in published] == ["shadow-diff-write-primary", "shadow-diff-write-candidate"]
    p_msg = published[0][1]
    c_msg = published[1][1]
    assert p_msg["role"] == "primary" and c_msg["role"] == "candidate"
    assert p_msg["request"]["headers"]["x-request-id"] == "req-replay-6001"
    assert c_msg["request"]["headers"]["x-request-id"] == "req-replay-6001"
    assert p_msg["db_row"]["order_id"] == "6001" and p_msg["db_row"]["total"] == 3150
    assert c_msg["db_row"]["order_id"] == "6001" and c_msg["db_row"]["total"] == 3150


def test_diff_engine_write_replay_exact_match_mismatch_and_read_stats_isolation(tmp_path: Path, monkeypatch) -> None:
    import json

    report_path = tmp_path / "diff-results.jsonl"
    monkeypatch.setenv("REPORT_PATH", str(report_path))
    diff_mod = _load_module("diff_engine_app", "diff-engine/app.py")
    client = TestClient(diff_mod.app)
    client.post("/reset")

    # 1. Exact match despite different serverTime & updated_at noise
    p_match = {
        "role": "primary",
        "event_type": "write_replay",
        "request": {"method": "POST", "uri": "/legacy/api/orders/7001", "headers": {"x-request-id": "req-w-match"}},
        "response": {"status": 200, "body": json.dumps({"ok": True, "orderId": "7001", "total": 1050, "serverTime": "t1"})},
        "db_row": {"order_id": "7001", "total": 1050, "status": "CREATED", "updated_at": "2026-01-01T00:00:00Z"},
    }
    c_match = {
        "role": "candidate",
        "event_type": "write_replay",
        "request": {"method": "POST", "uri": "/legacy/api/orders/7001", "headers": {"x-request-id": "req-w-match"}},
        "response": {"status": 200, "body": json.dumps({"ok": True, "orderId": "7001", "total": 1050, "serverTime": "t2"})},
        "db_row": {"order_id": "7001", "total": 1050, "status": "CREATED", "updated_at": "2026-01-01T00:00:05Z"},
    }
    diff_mod._handle_kafka_message("shadow-diff-write-primary", json.dumps(p_match).encode("utf-8"))
    diff_mod._handle_kafka_message("shadow-diff-write-candidate", json.dumps(c_match).encode("utf-8"))

    # 2. Business mismatch on total and db status
    p_mismatch = {
        "role": "primary",
        "event_type": "write_replay",
        "request": {"method": "PUT", "uri": "/legacy/api/orders/7002", "headers": {"x-request-id": "req-w-mismatch"}},
        "response": {"status": 200, "body": json.dumps({"ok": True, "orderId": "7002", "total": 1050, "status": "UPDATED"})},
        "db_row": {"order_id": "7002", "total": 1050, "status": "UPDATED", "updated_at": "t1"},
    }
    c_mismatch = {
        "role": "candidate",
        "event_type": "write_replay",
        "request": {"method": "PUT", "uri": "/legacy/api/orders/7002", "headers": {"x-request-id": "req-w-mismatch"}},
        "response": {"status": 200, "body": json.dumps({"ok": True, "orderId": "7002", "total": 1051, "status": "MISMATCHED"})},
        "db_row": {"order_id": "7002", "total": 1051, "status": "MISMATCHED", "updated_at": "t2"},
    }
    diff_mod._handle_kafka_message("shadow-diff-write-primary", json.dumps(p_mismatch).encode("utf-8"))
    diff_mod._handle_kafka_message("shadow-diff-write-candidate", json.dumps(c_mismatch).encode("utf-8"))

    stats = client.get("/stats").json()
    assert stats["total_candidate"] == 0, "Write replay must not pollute read-traffic total_candidate counter"
    assert stats["verdicts"]["EXACT_MATCH"] == 1
    assert stats["verdicts"]["BUSINESS_MISMATCH"] == 1

    results = client.get("/results?limit=10").json()["results"]
    by_id = {r["request_id"]: r for r in results}
    assert by_id["req-w-match"]["verdict"] == "EXACT_MATCH"
    assert by_id["req-w-mismatch"]["verdict"] == "BUSINESS_MISMATCH"
    assert "values_changed" in by_id["req-w-mismatch"]["diff"]


def test_docker_compose_defines_write_replay_worker_db_volumes_and_topics() -> None:
    import yaml

    compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]
    volumes = compose.get("volumes", {})

    assert "primary_db_data" in volumes
    assert "shadow_db_data" in volumes

    kafka_init_cmd = " ".join(services["kafka-init"]["command"])
    for topic in ("shadow-diff-write-requests", "shadow-diff-write-primary", "shadow-diff-write-candidate"):
        assert topic in kafka_init_cmd

    assert "write-replay-worker" in services
    worker = services["write-replay-worker"]
    assert worker["environment"]["CANDIDATE_BASE_URL"] == "http://mock-springboot:8080"
    assert "PRIMARY_DB_PATH" in worker["environment"]
    assert "SHADOW_DB_PATH" in worker["environment"]

    diff_env = services["diff-engine"]["environment"]
    assert diff_env["WRITE_PRIMARY_TOPIC"] == "shadow-diff-write-primary"
    assert diff_env["WRITE_CANDIDATE_TOPIC"] == "shadow-diff-write-candidate"


def test_diff_engine_http_status_mismatch_includes_diff_and_traffic_type(tmp_path: Path, monkeypatch) -> None:
    import json

    report_path = tmp_path / "diff-results.jsonl"
    monkeypatch.setenv("REPORT_PATH", str(report_path))
    diff_mod = _load_module("diff_engine_app_status", "diff-engine/app.py")
    client = TestClient(diff_mod.app)
    client.post("/reset")

    p_msg = {
        "role": "primary",
        "event_type": "write_replay",
        "request": {"method": "POST", "uri": "/legacy/api/orders/8001", "headers": {"x-request-id": "req-w-status"}},
        "response": {"status": 200, "body": json.dumps({"ok": True})},
    }
    c_msg = {
        "role": "candidate",
        "event_type": "write_replay",
        "request": {"method": "POST", "uri": "/legacy/api/orders/8001", "headers": {"x-request-id": "req-w-status"}},
        "response": {"status": 500, "body": json.dumps({"error": "Simulated Spring Boot 500"})},
    }
    diff_mod._handle_kafka_message("shadow-diff-write-primary", json.dumps(p_msg).encode("utf-8"))
    diff_mod._handle_kafka_message("shadow-diff-write-candidate", json.dumps(c_msg).encode("utf-8"))

    results = client.get("/results?limit=10").json()["results"]
    assert len(results) == 1
    res = results[0]
    assert res["request_id"] == "req-w-status"
    assert res["traffic_type"] == "write"
    assert res["verdict"] == "BUSINESS_MISMATCH"
    assert res["diff"] == {
        "values_changed": {
            "root['http_status']": {
                "old_value": 200,
                "new_value": 500,
            }
        }
    }


def test_reset_via_http_with_empty_baseline_orders(monkeypatch) -> None:
    import json

    init_mod = _load_module("init_shadow_db_http", "scripts/init_shadow_db.py")
    sent_payloads: list[tuple[str, dict]] = []

    class _FakeResponse:
        def __init__(self, body: bytes) -> None:
            self._body = body

        def read(self) -> bytes:
            return self._body

        def __enter__(self):
            return self

        def __exit__(self, *_args):
            return False

    def fake_urlopen(req, timeout=10):
        sent_payloads.append((req.full_url, json.loads(req.data.decode("utf-8"))))
        return _FakeResponse(json.dumps({"status": "reset", "count": 0}).encode("utf-8"))

    monkeypatch.setattr(init_mod.urllib.request, "urlopen", fake_urlopen)
    res = init_mod.reset_via_http("http://primary:8080", "http://candidate:8080", baseline_orders=[])

    assert res["primary"]["count"] == 0
    assert res["candidate"]["count"] == 0
    assert sent_payloads == [
        ("http://primary:8080/_admin/db/reset", {"orders": []}),
        ("http://candidate:8080/_admin/db/reset", {"orders": []}),
    ]


def test_write_replay_worker_handles_body_none(tmp_path: Path) -> None:
    import json

    worker_mod = _load_module("write_replay_worker_none", "write-replay-worker/worker.py")
    captured_bodies: list[bytes] = []
    published: list[tuple[str, dict]] = []

    def fake_http_replay(_method: str, _url: str, _headers: dict, body: bytes) -> tuple[int, str]:
        captured_bodies.append(body)
        return 200, json.dumps({"ok": True})

    worker = worker_mod.WriteReplayWorker(
        primary_db_path=str(tmp_path / "primary.db"),
        shadow_db_path=str(tmp_path / "shadow.db"),
        candidate_base_url="http://mock-springboot:8080",
        publish_fn=lambda topic, msg: published.append((topic, msg)),
        http_replay_fn=fake_http_replay,
    )

    recorded_event = json.dumps(
        {
            "role": "primary",
            "request": {
                "method": "DELETE",
                "uri": "/legacy/api/orders/9001",
                "headers": {"x-request-id": "req-delete-none"},
                "body": None,
            },
            "response": {"status": 200, "body": json.dumps({"ok": True})},
        }
    ).encode("utf-8")

    assert worker.process_record(recorded_event) is True
    assert captured_bodies == [b""]
    assert len(published) == 2




