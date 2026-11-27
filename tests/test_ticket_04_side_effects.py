"""Tests for Ticket 04: Side-Effect Mock/No-Op Adapter, Worker Capture, and 3D Diff."""

import importlib.util
from pathlib import Path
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


def test_mock_side_effects_service_capture_query_and_reset() -> None:
    se_mod = _load_module("mock_side_effects_t04", "mock-side-effects/app.py")
    client = TestClient(se_mod.app)

    assert client.post("/_side-effects/reset").status_code == 200

    p_res = client.post(
        "/_side-effects/capture/primary",
        headers={"X-Request-Id": "req-t04-1"},
        json={
            "effect_type": "payment_charge",
            "payload": {"orderId": "10001", "amount": 1000, "channel": "PAYMENT_GATEWAY"},
        },
    )
    assert p_res.status_code == 200
    assert p_res.json()["captured"] is True

    c_res = client.post(
        "/_side-effects/capture/candidate",
        headers={"X-Request-Id": "req-t04-1"},
        json={
            "effect_type": "payment_charge",
            "payload": {"orderId": "50001", "amount": 1000, "channel": "PAYMENT_GATEWAY"},
        },
    )
    assert c_res.status_code == 200

    # Also supports direct mock dependency endpoints
    m_res = client.post(
        "/mock/payment/charge",
        headers={"X-Request-Id": "req-t04-2", "X-Side-Effect-Role": "candidate"},
        json={"orderId": "50002", "amount": 2000},
    )
    assert m_res.status_code == 200
    assert m_res.json()["mocked"] is True

    fetched = client.get("/_side-effects/req-t04-1")
    assert fetched.status_code == 200
    data = fetched.json()
    assert len(data["primary"]) == 1
    assert len(data["candidate"]) == 1
    assert data["primary"][0]["payload"]["amount"] == 1000

    stats = client.get("/_side-effects/stats").json()
    assert stats["total_captured"] == 3
    assert stats["by_role"]["primary"] == 1
    assert stats["by_role"]["candidate"] == 2

    client.post("/_side-effects/reset")
    stats_after = client.get("/_side-effects/stats").json()
    assert stats_after["total_captured"] == 0
    assert client.get("/_side-effects/req-t04-1").json() == {
        "request_id": "req-t04-1",
        "primary": [],
        "candidate": [],
    }


def test_candidate_mock_adapter_isolates_real_external_and_supports_fault_injection(tmp_path: Path, monkeypatch) -> None:
    primary_db = tmp_path / "primary.db"
    shadow_db = tmp_path / "shadow.db"
    monkeypatch.setenv("PRIMARY_DB_PATH", str(primary_db))
    monkeypatch.setenv("SHADOW_DB_PATH", str(shadow_db))
    monkeypatch.setenv("SIDE_EFFECT_URL", "http://mock-side-effects:8080")
    monkeypatch.setenv("SIDE_EFFECT_ADAPTER", "mock")
    monkeypatch.setenv("SIDE_EFFECT_MOCK_URL", "http://mock-side-effects:8080")
    monkeypatch.setenv("REAL_EXTERNAL_URL", "http://real-external.invalid/charge")

    se_mod = _load_module("mock_side_effects_t04_iso", "mock-side-effects/app.py")
    legacy_mod = _load_module("mock_legacy_jsp_t04", "mock-legacy-jsp/app.py")
    sb_mod = _load_module("mock_springboot_t04", "mock-springboot/app.py")

    se_client = TestClient(se_mod.app)
    p_client = TestClient(legacy_mod.app)
    c_client = TestClient(sb_mod.app)

    se_client.post("/_side-effects/reset")
    p_client.post("/_admin/db/reset", json={"orders": []})
    c_client.post("/_admin/db/reset", json={"orders": []})
    c_client.post("/_mock/reset")

    real_calls: list[str] = []

    def fake_post(url: str, headers: dict, json_body: dict) -> None:
        if "real-external.invalid" in url:
            real_calls.append(url)
            return
        path = url.replace("http://mock-side-effects:8080", "")
        se_client.post(path, headers=headers, json=json_body)

    monkeypatch.setattr(legacy_mod, "_post_side_effect", fake_post)
    monkeypatch.setattr(sb_mod, "_post_side_effect", fake_post)

    payload = {"customerName": "Alice", "amount": 1000, "tax": 50, "total": 1050, "status": "CREATED"}
    p_resp = p_client.post("/legacy/api/orders", headers={"X-Request-Id": "req-iso-1"}, json=payload)
    c_resp = c_client.post("/api/v1/orders", headers={"X-Request-Id": "req-iso-1", "X-Replay-Worker": "true"}, json=payload)

    assert p_resp.status_code == 200
    assert c_resp.status_code == 200
    assert real_calls == []

    captured = se_client.get("/_side-effects/req-iso-1").json()
    assert len(captured["primary"]) == 1
    assert len(captured["candidate"]) == 1
    assert captured["primary"][0]["payload"]["amount"] == 1000
    assert captured["candidate"][0]["payload"]["amount"] == 1000

    # Fault injection: side_effect_mismatch keeps HTTP & DB matching Primary, alters side-effect only
    beh_resp = c_client.post("/_mock/behavior", json={"mode": "side_effect_mismatch"})
    assert beh_resp.status_code == 200
    c_resp_fault = c_client.post(
        "/api/v1/orders",
        headers={"X-Request-Id": "req-iso-2", "X-Replay-Worker": "true"},
        json=payload,
    )
    assert c_resp_fault.status_code == 200
    assert c_resp_fault.json()["amount"] == 1000
    assert c_resp_fault.json()["total"] == 1050
    assert c_resp_fault.json()["status"] == "CREATED"

    captured_fault = se_client.get("/_side-effects/req-iso-2").json()
    assert len(captured_fault["candidate"]) == 1
    assert captured_fault["candidate"][0]["payload"]["amount"] != 1000
    assert real_calls == []

    # Reset restores mode back to match
    reset_resp = c_client.post("/_mock/reset")
    assert reset_resp.status_code == 200
    assert reset_resp.json()["mode"] == "match"


def test_worker_captures_and_forwards_side_effects_to_diff_engine_3d(tmp_path: Path, monkeypatch) -> None:
    import json

    primary_db = tmp_path / "primary.db"
    shadow_db = tmp_path / "shadow.db"
    monkeypatch.setenv("PRIMARY_DB_PATH", str(primary_db))
    monkeypatch.setenv("SHADOW_DB_PATH", str(shadow_db))
    monkeypatch.setenv("SIDE_EFFECT_URL", "http://mock-side-effects:8080")
    monkeypatch.setenv("SIDE_EFFECT_ADAPTER", "mock")
    monkeypatch.setenv("SIDE_EFFECT_MOCK_URL", "http://mock-side-effects:8080")

    se_mod = _load_module("mock_side_effects_t04_w", "mock-side-effects/app.py")
    legacy_mod = _load_module("mock_legacy_jsp_t04_w", "mock-legacy-jsp/app.py")
    sb_mod = _load_module("mock_springboot_t04_w", "mock-springboot/app.py")
    worker_mod = _load_module("write_replay_worker_t04", "write-replay-worker/worker.py")
    diff_mod = _load_module("diff_engine_t04", "diff-engine/app.py")

    se_client = TestClient(se_mod.app)
    p_client = TestClient(legacy_mod.app)
    c_client = TestClient(sb_mod.app)

    se_client.post("/_side-effects/reset")
    p_client.post("/_admin/db/reset", json={"orders": []})
    c_client.post("/_admin/db/reset", json={"orders": []})
    c_client.post("/_mock/reset")

    def fake_post(url: str, headers: dict, json_body: dict) -> None:
        path = url.replace("http://mock-side-effects:8080", "")
        se_client.post(path, headers=headers, json=json_body)

    monkeypatch.setattr(legacy_mod, "_post_side_effect", fake_post)
    monkeypatch.setattr(sb_mod, "_post_side_effect", fake_post)

    published: list[tuple[str, dict]] = []

    def fake_publish(topic: str, message: dict) -> None:
        published.append((topic, message))

    def fake_http_replay(method: str, url: str, headers: dict, body: bytes) -> tuple[int, str]:
        path = url.replace("http://mock-springboot:8080", "")
        resp = c_client.request(method, path, headers=headers, content=body)
        return resp.status_code, resp.text

    def fake_side_effect_fetch(req_id: str) -> dict:
        return se_client.get(f"/_side-effects/{req_id}").json()

    worker = worker_mod.WriteReplayWorker(
        primary_db_path=str(primary_db),
        shadow_db_path=str(shadow_db),
        candidate_base_url="http://mock-springboot:8080",
        publish_fn=fake_publish,
        http_replay_fn=fake_http_replay,
        side_effect_fetch_fn=fake_side_effect_fetch,
        id_mapping_db_path=str(tmp_path / "id_mapping.db"),
    )

    # 1. Matching write with side effects -> EXACT_MATCH
    req1_id = "req-3d-match"
    order_payload = {"customerName": "Bob", "amount": 2000, "tax": 100, "total": 2100, "status": "CREATED"}
    raw_order_body = json.dumps(order_payload, separators=(",", ":"))
    p_resp1 = p_client.post("/legacy/api/orders", headers={"X-Request-Id": req1_id}, content=raw_order_body)
    kafka_rec1 = json.dumps(
        {
            "request": {
                "method": "POST",
                "uri": "/legacy/api/orders",
                "headers": {"x-request-id": req1_id, "content-type": "application/json"},
                "body": raw_order_body,
            },
            "response": {"status": p_resp1.status_code, "body": p_resp1.text},
        }
    ).encode("utf-8")

    assert worker.process_record(kafka_rec1) is True
    assert len(published) == 2
    p_snap1, c_snap1 = published[0][1], published[1][1]
    assert len(p_snap1["side_effects"]) == 1
    assert len(c_snap1["side_effects"]) == 1

    result1 = diff_mod._compare_pair(req1_id, p_snap1, c_snap1)
    assert result1["verdict"] == "EXACT_MATCH", result1

    # 2. side_effect_mismatch -> BUSINESS_MISMATCH with root['side_effects'] diff path
    published.clear()
    c_client.post("/_mock/behavior", json={"mode": "side_effect_mismatch"})
    req2_id = "req-3d-mismatch"
    p_resp2 = p_client.post("/legacy/api/orders", headers={"X-Request-Id": req2_id}, content=raw_order_body)
    kafka_rec2 = json.dumps(
        {
            "request": {
                "method": "POST",
                "uri": "/legacy/api/orders",
                "headers": {"x-request-id": req2_id, "content-type": "application/json"},
                "body": raw_order_body,
            },
            "response": {"status": p_resp2.status_code, "body": p_resp2.text},
        }
    ).encode("utf-8")

    assert worker.process_record(kafka_rec2) is True
    p_snap2, c_snap2 = published[0][1], published[1][1]
    result2 = diff_mod._compare_pair(req2_id, p_snap2, c_snap2)
    assert result2["verdict"] == "BUSINESS_MISMATCH", result2
    diff_json = json.dumps(result2["diff"])
    assert "root['side_effects']" in diff_json, result2


def test_candidate_noop_and_unknown_adapter_never_call_real_external(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.setenv("SHADOW_DB_PATH", str(tmp_path / "shadow.db"))
    monkeypatch.setenv("REAL_EXTERNAL_URL", "http://real-external.invalid/charge")
    monkeypatch.setenv("SIDE_EFFECT_MOCK_URL", "http://mock-side-effects:8080")

    repo_root = Path(__file__).resolve().parents[1]
    sb_mod = _load_module("mock_springboot_noop_test", repo_root / "mock-springboot" / "app.py")
    called_urls: list[str] = []
    monkeypatch.setattr(sb_mod, "_post_side_effect", lambda url, headers, body: called_urls.append(url))

    c_client = TestClient(sb_mod.app)

    # noop -> zero external calls
    monkeypatch.setenv("SIDE_EFFECT_ADAPTER", "noop")
    r1 = c_client.post(
        "/api/v1/orders",
        headers={"X-Request-Id": "req-noop", "X-Replay-Worker": "true"},
        json={"customerName": "Alice", "amount": 100, "tax": 5, "total": 105, "status": "PAID"},
    )
    assert r1.status_code == 200
    assert called_urls == []

    # unknown/typo adapter -> safe fallback to mock, never real external
    monkeypatch.setenv("SIDE_EFFECT_ADAPTER", "typo-value")
    r2 = c_client.post(
        "/api/v1/orders",
        headers={"X-Request-Id": "req-typo", "X-Replay-Worker": "true"},
        json={"customerName": "Bob", "amount": 100, "tax": 5, "total": 105, "status": "PAID"},
    )
    assert r2.status_code == 200
    assert called_urls == ["http://mock-side-effects:8080/_side-effects/capture/candidate"]
