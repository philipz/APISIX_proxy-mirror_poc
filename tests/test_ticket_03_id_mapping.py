"""Tests for Ticket 03: ID Mapping, Auto-incremented IDs, and State Chain."""

import importlib.util
from pathlib import Path
import sqlite3
import sys

from fastapi.testclient import TestClient
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
APISIX_CONF_PATH = REPO_ROOT / "conf" / "apisix.yaml"


def _load_module(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, REPO_ROOT / rel_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_apisix_write_route_supports_collection_and_item_uris() -> None:
    config = yaml.safe_load(APISIX_CONF_PATH.read_text(encoding="utf-8"))
    routes = {r["id"]: r for r in config.get("routes", [])}
    route = routes["order-write-primary-only"]

    assert route["uris"] == ["/legacy/api/orders", "/legacy/api/orders/*"]
    assert route["methods"] == ["POST", "PUT", "DELETE"]
    assert "proxy-mirror" not in route["plugins"]
    assert route["plugins"]["kafka-logger"]["kafka_topic"] == "shadow-diff-write-requests"


def test_autoincrement_post_distinct_sequences_timestamps_and_put_delete_lifecycle(tmp_path: Path, monkeypatch) -> None:
    primary_db = tmp_path / "primary.db"
    shadow_db = tmp_path / "shadow.db"
    monkeypatch.setenv("PRIMARY_DB_PATH", str(primary_db))
    monkeypatch.setenv("SHADOW_DB_PATH", str(shadow_db))

    legacy_mod = _load_module("mock_legacy_jsp_t03", "mock-legacy-jsp/app.py")
    sb_mod = _load_module("mock_springboot_t03", "mock-springboot/app.py")

    p_client = TestClient(legacy_mod.app)
    c_client = TestClient(sb_mod.app)

    assert p_client.post("/_admin/db/reset", json={"orders": []}).status_code == 200
    assert c_client.post("/_admin/db/reset", json={"orders": []}).status_code == 200

    # Collection POST generates distinct auto-incremented IDs and timestamps
    payload = {"customerName": "Charlie", "amount": 1200, "tax": 60, "total": 1260, "status": "CREATED"}
    p_post = p_client.post("/legacy/api/orders", json=payload)
    c_post = c_client.post("/api/v1/orders", headers={"X-Replay-Worker": "true"}, json=payload)

    assert p_post.status_code == 200
    assert c_post.status_code == 200
    p_data = p_post.json()
    c_data = c_post.json()

    primary_id = str(p_data["orderId"])
    candidate_id = str(c_data["orderId"])
    assert primary_id != candidate_id
    assert p_data["createdAt"] and p_data["updatedAt"] and p_data["serverTime"]
    assert c_data["createdAt"] and c_data["updatedAt"] and c_data["serverTime"]

    # Second POST increments each sequence independently
    p_post2 = p_client.post("/legacy/api/orders", json=payload)
    c_post2 = c_client.post("/api/v1/orders", headers={"X-Replay-Worker": "true"}, json=payload)
    assert int(p_post2.json()["orderId"]) == int(primary_id) + 1
    assert int(c_post2.json()["orderId"]) == int(candidate_id) + 1

    # PUT updates existing order and preserves created_at
    put_payload = {"orderId": primary_id, "customerName": "Charlie", "amount": 1800, "tax": 90, "total": 1890, "status": "PAID"}
    p_put = p_client.put(f"/legacy/api/orders/{primary_id}", json=put_payload)
    assert p_put.status_code == 200
    assert p_put.json()["total"] == 1890
    assert p_put.json()["createdAt"] == p_data["createdAt"]

    # DELETE removes existing order and is idempotent (returns 200)
    assert p_client.delete(f"/legacy/api/orders/{primary_id}").status_code == 200
    assert c_client.delete(f"/api/v1/orders/{candidate_id}", headers={"X-Replay-Worker": "true"}).status_code == 200

    # Reset restores initial sequences
    assert p_client.post("/_admin/db/reset", json={"orders": []}).status_code == 200
    p_reset_post = p_client.post("/legacy/api/orders", json=payload)
    assert str(p_reset_post.json()["orderId"]) == primary_id

    with sqlite3.connect(primary_db) as conn:
        cols = [r[1] for r in conn.execute("PRAGMA table_info(orders)").fetchall()]
        assert "created_at" in cols and "updated_at" in cols


def test_write_replay_worker_maps_collection_post_and_rewrites_put_delete_chain(tmp_path: Path, monkeypatch) -> None:
    import json

    primary_db = tmp_path / "primary.db"
    shadow_db = tmp_path / "shadow.db"
    monkeypatch.setenv("PRIMARY_DB_PATH", str(primary_db))
    monkeypatch.setenv("SHADOW_DB_PATH", str(shadow_db))

    legacy_mod = _load_module("mock_legacy_jsp_w3", "mock-legacy-jsp/app.py")
    sb_mod = _load_module("mock_springboot_w3", "mock-springboot/app.py")
    worker_mod = _load_module("write_replay_worker_t03", "write-replay-worker/worker.py")

    p_client = TestClient(legacy_mod.app)
    c_client = TestClient(sb_mod.app)
    p_client.post("/_admin/db/reset", json={"orders": []})
    c_client.post("/_admin/db/reset", json={"orders": []})
    c_client.post("/_mock/reset")

    published: list[tuple[str, dict]] = []
    replayed_calls: list[tuple[str, str, dict]] = []

    def fake_publish(topic: str, message: dict) -> None:
        published.append((topic, message))

    def fake_http_replay(method: str, url: str, headers: dict, body: bytes) -> tuple[int, str]:
        path = url.replace("http://mock-springboot:8080", "")
        parsed_body = json.loads(body.decode("utf-8")) if body else {}
        replayed_calls.append((method, path, parsed_body))
        r = c_client.request(method, path, headers=headers, content=body)
        return r.status_code, r.text

    worker = worker_mod.WriteReplayWorker(
        primary_db_path=str(primary_db),
        shadow_db_path=str(shadow_db),
        candidate_base_url="http://mock-springboot:8080",
        publish_fn=fake_publish,
        http_replay_fn=fake_http_replay,
    )

    # 1. Collection POST
    create_body = {"customerName": "Dana", "amount": 2000, "tax": 100, "total": 2100, "status": "CREATED"}
    p_post = p_client.post("/legacy/api/orders", json=create_body)
    assert p_post.status_code == 200
    primary_id = str(p_post.json()["orderId"])

    assert worker.process_record(
        json.dumps(
            {
                "role": "primary",
                "request": {
                    "method": "POST",
                    "uri": "/legacy/api/orders",
                    "headers": {"x-request-id": "req-t03-post", "content-type": "application/json"},
                    "body": json.dumps(create_body),
                },
                "response": {"status": p_post.status_code, "body": p_post.text},
            }
        ).encode("utf-8")
    )

    assert replayed_calls[0][0] == "POST"
    assert replayed_calls[0][1] == "/api/v1/orders"

    p_snap_1, c_snap_1 = published[0][1], published[1][1]
    assert "id_mapping" in p_snap_1 and "id_mapping" in c_snap_1
    candidate_id = c_snap_1["id_mapping"]["candidate_id"]
    assert p_snap_1["id_mapping"] == {"primary_id": primary_id, "candidate_id": candidate_id}
    assert primary_id != candidate_id
    assert p_snap_1["db_row"]["order_id"] == primary_id
    assert c_snap_1["db_row"]["order_id"] == candidate_id

    # 2. PUT with primary_id in URI and orderId in body
    published.clear()
    put_body = {
        "orderId": primary_id,
        "customerName": "Dana",
        "amount": 2500,
        "tax": 125,
        "total": 2625,
        "status": "PAID",
    }
    p_put = p_client.put(f"/legacy/api/orders/{primary_id}", json=put_body)
    assert p_put.status_code == 200

    assert worker.process_record(
        json.dumps(
            {
                "role": "primary",
                "request": {
                    "method": "PUT",
                    "uri": f"/legacy/api/orders/{primary_id}",
                    "headers": {"x-request-id": "req-t03-put", "content-type": "application/json"},
                    "body": json.dumps(put_body),
                },
                "response": {"status": p_put.status_code, "body": p_put.text},
            }
        ).encode("utf-8")
    )

    assert replayed_calls[1][0] == "PUT"
    assert replayed_calls[1][1] == f"/api/v1/orders/{candidate_id}"
    assert replayed_calls[1][2]["orderId"] == candidate_id
    p_snap_2, c_snap_2 = published[0][1], published[1][1]
    assert p_snap_2["id_mapping"] == {"primary_id": primary_id, "candidate_id": candidate_id}
    assert c_snap_2["db_row"]["order_id"] == candidate_id
    assert c_snap_2["db_row"]["total"] == 2625

    # 3. DELETE with primary_id in URI
    published.clear()
    p_del = p_client.delete(f"/legacy/api/orders/{primary_id}")
    assert p_del.status_code == 200

    assert worker.process_record(
        json.dumps(
            {
                "role": "primary",
                "request": {
                    "method": "DELETE",
                    "uri": f"/legacy/api/orders/{primary_id}",
                    "headers": {"x-request-id": "req-t03-del"},
                    "body": None,
                },
                "response": {"status": p_del.status_code, "body": p_del.text},
            }
        ).encode("utf-8")
    )

    assert replayed_calls[2][0] == "DELETE"
    assert replayed_calls[2][1] == f"/api/v1/orders/{candidate_id}"
    p_snap_3, c_snap_3 = published[0][1], published[1][1]
    assert p_snap_3["db_row"] is None
    assert c_snap_3["db_row"] is None
    assert c_snap_3["response"]["status"] == 200
    assert c_snap_3["id_mapping"] == {"primary_id": primary_id, "candidate_id": candidate_id}


def test_diff_engine_normalizes_mapped_ids_and_timestamps_for_lifecycle(tmp_path: Path, monkeypatch) -> None:
    import json

    report_path = tmp_path / "diff-results.jsonl"
    monkeypatch.setenv("REPORT_PATH", str(report_path))
    diff_mod = _load_module("diff_engine_t03", "diff-engine/app.py")
    client = TestClient(diff_mod.app)
    client.post("/reset")

    id_mapping = {"primary_id": "10001", "candidate_id": "50001"}

    # POST pair with different IDs and different timestamps
    p_post = {
        "role": "primary",
        "event_type": "write_replay",
        "id_mapping": id_mapping,
        "request": {"method": "POST", "uri": "/legacy/api/orders", "headers": {"x-request-id": "req-de-post"}},
        "response": {
            "status": 200,
            "body": json.dumps({
                "ok": True,
                "orderId": "10001",
                "total": 2100,
                "status": "CREATED",
                "createdAt": "2026-01-01T00:00:00Z",
                "updatedAt": "2026-01-01T00:00:00Z",
                "serverTime": "2026-01-01T00:00:00Z",
            }),
        },
        "db_row": {
            "order_id": "10001",
            "total": 2100,
            "status": "CREATED",
            "created_at": "2026-01-01T00:00:00Z",
            "updated_at": "2026-01-01T00:00:00Z",
        },
    }
    c_post = {
        "role": "candidate",
        "event_type": "write_replay",
        "id_mapping": id_mapping,
        "request": {"method": "POST", "uri": "/legacy/api/orders", "headers": {"x-request-id": "req-de-post"}},
        "response": {
            "status": 200,
            "body": json.dumps({
                "ok": True,
                "orderId": "50001",
                "total": 2100,
                "status": "CREATED",
                "createdAt": "2026-01-01T00:00:02Z",
                "updatedAt": "2026-01-01T00:00:02Z",
                "serverTime": "2026-01-01T00:00:02Z",
            }),
        },
        "db_row": {
            "order_id": "50001",
            "total": 2100,
            "status": "CREATED",
            "created_at": "2026-01-01T00:00:02Z",
            "updated_at": "2026-01-01T00:00:02Z",
        },
    }

    # DELETE pair with different IDs and null db_row
    p_del = {
        "role": "primary",
        "event_type": "write_replay",
        "id_mapping": id_mapping,
        "request": {"method": "DELETE", "uri": "/legacy/api/orders/10001", "headers": {"x-request-id": "req-de-del"}},
        "response": {"status": 200, "body": json.dumps({"ok": True, "orderId": "10001", "method": "DELETE", "serverTime": "t1"})},
        "db_row": None,
    }
    c_del = {
        "role": "candidate",
        "event_type": "write_replay",
        "id_mapping": id_mapping,
        "request": {"method": "DELETE", "uri": "/legacy/api/orders/10001", "headers": {"x-request-id": "req-de-del"}},
        "response": {"status": 200, "body": json.dumps({"ok": True, "orderId": "50001", "method": "DELETE", "serverTime": "t2"})},
        "db_row": None,
    }

    # Business mismatch must still be caught even with id_mapping
    c_mismatch = {
        "role": "candidate",
        "event_type": "write_replay",
        "id_mapping": id_mapping,
        "request": {"method": "PUT", "uri": "/legacy/api/orders/10001", "headers": {"x-request-id": "req-de-mismatch"}},
        "response": {"status": 200, "body": json.dumps({"ok": True, "orderId": "50001", "total": 9999})},
        "db_row": {"order_id": "50001", "total": 9999, "created_at": "t2", "updated_at": "t2"},
    }
    p_mismatch = {
        "role": "primary",
        "event_type": "write_replay",
        "id_mapping": id_mapping,
        "request": {"method": "PUT", "uri": "/legacy/api/orders/10001", "headers": {"x-request-id": "req-de-mismatch"}},
        "response": {"status": 200, "body": json.dumps({"ok": True, "orderId": "10001", "total": 2100})},
        "db_row": {"order_id": "10001", "total": 2100, "created_at": "t1", "updated_at": "t1"},
    }

    for topic, msg in (
        ("shadow-diff-write-primary", p_post),
        ("shadow-diff-write-candidate", c_post),
        ("shadow-diff-write-primary", p_del),
        ("shadow-diff-write-candidate", c_del),
        ("shadow-diff-write-primary", p_mismatch),
        ("shadow-diff-write-candidate", c_mismatch),
    ):
        diff_mod._handle_kafka_message(topic, json.dumps(msg).encode("utf-8"))

    results = {r["request_id"]: r for r in client.get("/results?limit=10").json()["results"]}
    assert results["req-de-post"]["verdict"] == "EXACT_MATCH"
    assert results["req-de-del"]["verdict"] == "EXACT_MATCH"
    assert results["req-de-mismatch"]["verdict"] == "BUSINESS_MISMATCH"


def test_rewrite_request_body_ids_recursively_rewrites_nested_dict_and_list() -> None:
    import json

    worker_mod = _load_module("write_replay_worker_nested_t03", "write-replay-worker/worker.py")

    payload = {
        "orderId": "10001",
        "meta": {"id": 10001, "unrelatedId": "10001"},
        "items": [
            {"order_id": "10001", "sku": "SKU-1"},
            {"orderId": "99999", "nested": [{"id": "10001"}]},
        ],
    }

    rewritten = json.loads(
        worker_mod.rewrite_request_body_ids(json.dumps(payload), "10001", "50001").decode("utf-8")
    )

    assert rewritten["orderId"] == "50001"
    assert rewritten["meta"]["id"] == 50001
    assert rewritten["meta"]["unrelatedId"] == "10001"
    assert rewritten["items"][0]["order_id"] == "50001"
    assert rewritten["items"][1]["orderId"] == "99999"
    assert rewritten["items"][1]["nested"][0]["id"] == "50001"

    # When candidate_id is None, _encode_body / rewrite_request_body_ids preserves original body
    encoded = worker_mod._encode_body(payload)
    assert json.loads(encoded.decode("utf-8")) == payload
    assert worker_mod.rewrite_request_body_ids(payload, "10001", None) == encoded



