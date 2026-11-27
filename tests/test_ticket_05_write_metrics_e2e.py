"""Tests for Ticket 05: Write Metrics Separation, Report Endpoints, DB Mismatch, and E2E Regression."""

import importlib.util
import json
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


def _kafka_read_msg(role: str, req_id: str, uri: str, body: dict, status: int = 200) -> bytes:
    return json.dumps(
        {
            "role": role,
            "request": {"uri": uri, "headers": {"x-request-id": req_id}},
            "response": {"status": status, "body": json.dumps(body)},
            "latency": 10.0,
        }
    ).encode("utf-8")


def _kafka_write_msg(
    role: str,
    req_id: str,
    uri: str,
    body: dict,
    db_row: dict | None,
    side_effects: list[dict] | None = None,
    status: int = 200,
) -> bytes:
    return json.dumps(
        {
            "role": role,
            "event_type": "write_replay",
            "request": {"uri": uri, "headers": {"x-request-id": req_id}},
            "response": {"status": status, "body": json.dumps(body)},
            "db_row": db_row,
            "side_effects": side_effects or [],
            "latency": 12.0,
        }
    ).encode("utf-8")


def test_diff_engine_stats_separates_read_and_write_verdicts_and_resets(tmp_path: Path, monkeypatch) -> None:
    report_path = tmp_path / "diff-results.jsonl"
    monkeypatch.setenv("REPORT_PATH", str(report_path))
    diff_mod = _load_module("diff_engine_t05_stats", "diff-engine/app.py")
    client = TestClient(diff_mod.app)

    assert client.post("/reset").status_code == 200

    # 1. READ EXACT_MATCH
    diff_mod._handle_kafka_message(
        "shadow-diff-primary",
        _kafka_read_msg("primary", "r-exact", "/api/v1/orders/1001", {"orderId": "1001", "amount": 1000}),
    )
    diff_mod._handle_kafka_message(
        "shadow-diff-candidate",
        _kafka_read_msg("candidate", "r-exact", "/api/v1/orders/1001", {"orderId": "1001", "amount": 1000}),
    )

    # 2. READ NOISE_ONLY_DIFF
    diff_mod._handle_kafka_message(
        "shadow-diff-primary",
        _kafka_read_msg("primary", "r-noise", "/api/v1/orders/1002", {"orderId": "1002", "amount": 1000}),
    )
    diff_mod._handle_kafka_message(
        "shadow-diff-candidate",
        _kafka_read_msg("candidate", "r-noise", "/api/v1/orders/1002", {"orderId": "1002", "amount": "1000.00"}),
    )

    # 3. WRITE EXACT_MATCH
    row_ok = {"order_id": "10001", "amount": 1500, "status": "CREATED"}
    se_ok = [{"effect_type": "payment_charge", "payload": {"amount": 1500}}]
    diff_mod._handle_kafka_message(
        "shadow-diff-write-primary",
        _kafka_write_msg("primary", "w-exact", "/legacy/api/orders", {"orderId": "10001", "amount": 1500}, row_ok, se_ok),
    )
    diff_mod._handle_kafka_message(
        "shadow-diff-write-candidate",
        _kafka_write_msg("candidate", "w-exact", "/api/v1/orders", {"orderId": "10001", "amount": 1500}, row_ok, se_ok),
    )

    # 4. WRITE BUSINESS_MISMATCH
    row_bad = {"order_id": "10002", "amount": 1500, "status": "MISMATCHED"}
    diff_mod._handle_kafka_message(
        "shadow-diff-write-primary",
        _kafka_write_msg("primary", "w-mismatch", "/legacy/api/orders", {"orderId": "10002", "amount": 1500}, row_ok, se_ok),
    )
    diff_mod._handle_kafka_message(
        "shadow-diff-write-candidate",
        _kafka_write_msg("candidate", "w-mismatch", "/api/v1/orders", {"orderId": "10002", "amount": 1500}, row_bad, se_ok),
    )

    # 5. One pending WRITE primary (unpaired)
    diff_mod._handle_kafka_message(
        "shadow-diff-write-primary",
        _kafka_write_msg("primary", "w-pending", "/legacy/api/orders", {"orderId": "10003"}, row_ok, se_ok),
    )

    stats = client.get("/stats").json()

    # Backwards-compatible top-level keys
    assert stats["total_primary"] == 2
    assert stats["total_candidate"] == 2
    assert stats["total_write_primary"] == 3
    assert stats["total_write_candidate"] == 2
    assert stats["pending_count"] == 1
    assert stats["verdicts"]["EXACT_MATCH"] == 2
    assert stats["verdicts"]["NOISE_ONLY_DIFF"] == 1
    assert stats["verdicts"]["BUSINESS_MISMATCH"] == 1

    # Separated READ vs WRITE breakdown
    by_type = stats["by_traffic_type"]
    assert by_type["read"]["total_primary"] == 2
    assert by_type["read"]["total_candidate"] == 2
    assert by_type["read"]["total_compared"] == 2
    assert by_type["read"]["pending_count"] == 0
    assert by_type["read"]["verdicts"] == {
        "EXACT_MATCH": 1,
        "NOISE_ONLY_DIFF": 1,
        "BUSINESS_MISMATCH": 0,
        "SHADOW_MISSING_OR_TIMEOUT": 0,
    }

    assert by_type["write"]["total_primary"] == 3
    assert by_type["write"]["total_candidate"] == 2
    assert by_type["write"]["total_compared"] == 2
    assert by_type["write"]["pending_count"] == 1
    assert by_type["write"]["verdicts"] == {
        "EXACT_MATCH": 1,
        "NOISE_ONLY_DIFF": 0,
        "BUSINESS_MISMATCH": 1,
        "SHADOW_MISSING_OR_TIMEOUT": 0,
    }

    # Reset clears both legacy and separated counters
    assert client.post("/reset").status_code == 200
    reset_stats = client.get("/stats").json()
    assert reset_stats["total_primary"] == 0
    assert reset_stats["total_write_primary"] == 0
    assert reset_stats["pending_count"] == 0
    assert reset_stats["by_traffic_type"]["read"]["total_compared"] == 0
    assert reset_stats["by_traffic_type"]["write"]["total_compared"] == 0
    assert reset_stats["by_traffic_type"]["write"]["verdicts"]["BUSINESS_MISMATCH"] == 0
    assert not report_path.exists()


def test_diff_engine_results_filtering_report_and_jsonl_include_traffic_type(tmp_path: Path, monkeypatch) -> None:
    report_path = tmp_path / "diff-results.jsonl"
    monkeypatch.setenv("REPORT_PATH", str(report_path))
    diff_mod = _load_module("diff_engine_t05_report", "diff-engine/app.py")
    client = TestClient(diff_mod.app)

    assert client.post("/reset").status_code == 200

    # READ mismatch
    diff_mod._handle_kafka_message(
        "shadow-diff-primary",
        _kafka_read_msg("primary", "r-bad", "/api/v1/orders/1001", {"orderId": "1001", "amount": 1000}),
    )
    diff_mod._handle_kafka_message(
        "shadow-diff-candidate",
        _kafka_read_msg("candidate", "r-bad", "/api/v1/orders/1001", {"orderId": "1001", "amount": 9999}),
    )

    # WRITE exact + WRITE mismatch
    row_ok = {"order_id": "10001", "amount": 1500, "status": "CREATED"}
    row_bad = {"order_id": "10002", "amount": 1600, "status": "CREATED"}
    se_ok = [{"effect_type": "payment_charge", "payload": {"amount": 1500}}]
    diff_mod._handle_kafka_message(
        "shadow-diff-write-primary",
        _kafka_write_msg("primary", "w-ok", "/legacy/api/orders", {"orderId": "10001", "amount": 1500}, row_ok, se_ok),
    )
    diff_mod._handle_kafka_message(
        "shadow-diff-write-candidate",
        _kafka_write_msg("candidate", "w-ok", "/api/v1/orders", {"orderId": "10001", "amount": 1500}, row_ok, se_ok),
    )
    diff_mod._handle_kafka_message(
        "shadow-diff-write-primary",
        _kafka_write_msg("primary", "w-bad", "/legacy/api/orders", {"orderId": "10002", "amount": 1500}, row_ok, se_ok),
    )
    diff_mod._handle_kafka_message(
        "shadow-diff-write-candidate",
        _kafka_write_msg("candidate", "w-bad", "/api/v1/orders", {"orderId": "10002", "amount": 1500}, row_bad, se_ok),
    )

    # Filter /results by traffic_type and verdict
    write_only = client.get("/results?traffic_type=write").json()
    assert write_only["count"] == 2
    assert [r["request_id"] for r in write_only["results"]] == ["w-ok", "w-bad"]

    write_mismatch = client.get("/results?traffic_type=write&verdict=BUSINESS_MISMATCH").json()
    assert write_mismatch["count"] == 1
    assert write_mismatch["results"][0]["request_id"] == "w-bad"

    # Structured /report separates read vs write summary and lists mismatch details
    report = client.get("/report").json()
    assert report["summary"]["read"]["total_compared"] == 1
    assert report["summary"]["read"]["verdicts"]["BUSINESS_MISMATCH"] == 1
    assert report["summary"]["write"]["total_compared"] == 2
    assert report["summary"]["write"]["verdicts"]["EXACT_MATCH"] == 1
    assert report["summary"]["write"]["verdicts"]["BUSINESS_MISMATCH"] == 1
    assert [m["request_id"] for m in report["mismatches"]] == ["r-bad", "w-bad"]
    assert all("traffic_type" in m and "verdict" in m for m in report["mismatches"])

    # JSONL report file preserves traffic_type
    lines = [json.loads(line) for line in report_path.read_text(encoding="utf-8").splitlines() if line.strip()]
    assert len(lines) == 3
    assert [entry["traffic_type"] for entry in lines] == ["read", "write", "write"]


def test_mock_springboot_db_mismatch_mutates_db_only_keeping_http_and_side_effect_consistent(
    tmp_path: Path, monkeypatch
) -> None:
    import sqlite3

    shadow_db = tmp_path / "shadow.db"
    monkeypatch.setenv("SHADOW_DB_PATH", str(shadow_db))
    monkeypatch.setenv("SIDE_EFFECT_ADAPTER", "mock")
    monkeypatch.setenv("SIDE_EFFECT_MOCK_URL", "http://mock-side-effects:8080")

    sb_mod = _load_module("mock_springboot_t05_db_mismatch", "mock-springboot/app.py")
    client = TestClient(sb_mod.app)
    assert client.post("/_admin/db/reset", json={"orders": []}).status_code == 200
    assert client.post("/_mock/reset").status_code == 200

    captured_side_effects: list[dict] = []

    def fake_post(url: str, headers: dict, json_body: dict) -> None:
        captured_side_effects.append(json_body)

    monkeypatch.setattr(sb_mod, "_post_side_effect", fake_post)

    beh = client.post("/_mock/behavior", json={"mode": "db_mismatch"})
    assert beh.status_code == 200, beh.text
    assert beh.json()["mode"] == "db_mismatch"

    resp = client.post(
        "/api/v1/orders",
        headers={"X-Request-Id": "req-db-mismatch-1", "X-Replay-Worker": "true"},
        json={"customerName": "Bob", "amount": 2000, "tax": 100, "total": 2100, "status": "CREATED"},
    )
    assert resp.status_code == 200
    body = resp.json()
    # HTTP response stays consistent with input
    assert body["amount"] == 2000
    assert body["tax"] == 100
    assert body["total"] == 2100
    assert body["status"] == "CREATED"

    # Side-effect payload stays consistent with input
    assert len(captured_side_effects) == 1
    assert captured_side_effects[0]["payload"]["total"] == 2100
    assert captured_side_effects[0]["payload"]["status"] == "CREATED"

    # Shadow DB row has the injected mismatch
    with sqlite3.connect(shadow_db) as conn:
        row = conn.execute(
            "SELECT tax, total, status FROM orders WHERE order_id = ?",
            (body["orderId"],),
        ).fetchone()
    assert row is not None
    assert row[0] == 101
    assert row[1] == 2101
    assert row[2] == "DB_MISMATCHED"


def test_e2e_regression_script_runs_baseline_positive_negative_and_verifies_stats(monkeypatch) -> None:
    e2e_mod = _load_module("verify_write_e2e_regression_t05", "scripts/verify_write_e2e_regression.py")

    calls: list[tuple[str, str, dict | None]] = []
    req_counter = {"n": 0}
    behavior = {"mode": "match"}
    shadow_db_state: dict[str, dict] = {}
    id_map: dict[str, str] = {}
    verdicts: dict[str, dict] = {}

    def fake_reset_via_http(primary_admin: str, candidate_admin: str) -> dict:
        calls.append(("RESET_DB", f"{primary_admin}|{candidate_admin}", None))
        shadow_db_state.clear()
        id_map.clear()
        verdicts.clear()
        return {"primary": {"count": 1}, "candidate": {"count": 1}}

    def fake_http_json(url: str, method: str = "GET", body: dict | None = None) -> tuple[int, dict, dict]:
        calls.append((method, url, body))
        if url.endswith("/_mock/behavior") and method == "POST":
            behavior["mode"] = (body or {}).get("mode", "match")
            return 200, {}, {"status": "updated", "mode": behavior["mode"]}
        if url.endswith("/_mock/reset") and method == "POST":
            behavior["mode"] = "match"
            return 200, {}, {"status": "reset", "mode": "match"}
        if url.endswith("/_side-effects/reset") or url.endswith("/reset"):
            return 200, {}, {"status": "reset"}
        if url.endswith("/_mock/stats"):
            return 200, {}, {"write_requests": 0, "replayed_write_requests": 5, "mode": behavior["mode"]}
        if url.endswith("/_side-effects/stats"):
            return 200, {}, {"total_captured": 10, "real_external_calls": 0}
        if "/_side-effects/" in url:
            return 200, {}, {"primary": [{"effect_type": "payment_charge"}], "candidate": [{"effect_type": "payment_charge"}]}

        if "/legacy/api/orders/warmup" in url:
            return 200, {}, {"ok": True}

        if "/legacy/" in url:
            req_counter["n"] += 1
            req_id = f"e2e-req-{req_counter['n']}"
            mode = behavior["mode"]
            if method == "GET":
                verdict = "BUSINESS_MISMATCH" if mode == "mismatch" else ("NOISE_ONLY_DIFF" if mode == "noise" else "EXACT_MATCH")
                verdicts[req_id] = {
                    "request_id": req_id,
                    "uri": url,
                    "traffic_type": "read",
                    "verdict": verdict,
                    "diff": {"values_changed": {"root['tax']": {"old_value": 50, "new_value": 51}}} if verdict == "BUSINESS_MISMATCH" else None,
                }
                return 200, {"x-request-id": req_id}, {"orderId": "1001"}

            # WRITE methods
            if method == "POST":
                primary_id = f"1000{req_counter['n']}"
                candidate_id = f"5000{req_counter['n']}"
                id_map[primary_id] = candidate_id
                shadow_db_state[candidate_id] = {
                    "order_id": candidate_id,
                    "amount": (body or {}).get("amount", 1000),
                    "total": (body or {}).get("total", 1050),
                    "status": (body or {}).get("status", "CREATED"),
                }
            elif method == "PUT":
                primary_id = url.rstrip("/").split("/")[-1]
                candidate_id = id_map[primary_id]
                shadow_db_state[candidate_id] = {
                    "order_id": candidate_id,
                    "amount": (body or {}).get("amount", 1000),
                    "total": (body or {}).get("total", 1050),
                    "status": (body or {}).get("status", "PAID"),
                }
            elif method == "DELETE":
                primary_id = url.rstrip("/").split("/")[-1]
                candidate_id = id_map[primary_id]
                shadow_db_state.pop(candidate_id, None)
            else:
                primary_id = "10001"

            if mode == "mismatch":
                diff = {"values_changed": {"root['http']['tax']": {}, "root['db']['tax']": {}}}
                verdict = "BUSINESS_MISMATCH"
            elif mode == "db_mismatch":
                diff = {"values_changed": {"root['db']['total']": {"old_value": 2100, "new_value": 2101}}}
                verdict = "BUSINESS_MISMATCH"
            elif mode == "side_effect_mismatch":
                diff = {"values_changed": {"root['side_effects'][0]['payload']['amount']": {"old_value": 2000, "new_value": 2100}}}
                verdict = "BUSINESS_MISMATCH"
            else:
                diff = None
                verdict = "EXACT_MATCH"

            verdicts[req_id] = {
                "request_id": req_id,
                "uri": url,
                "traffic_type": "write",
                "verdict": verdict,
                "diff": diff,
            }
            return 200, {"x-request-id": req_id}, {"orderId": primary_id}

        if "/results" in url:
            return 200, {}, {"count": len(verdicts), "results": list(verdicts.values())}

        if url.endswith("/stats"):
            read_items = [v for v in verdicts.values() if v["traffic_type"] == "read"]
            write_items = [v for v in verdicts.values() if v["traffic_type"] == "write"]

            def _counts(items: list[dict]) -> dict[str, int]:
                c = {"EXACT_MATCH": 0, "NOISE_ONLY_DIFF": 0, "BUSINESS_MISMATCH": 0, "SHADOW_MISSING_OR_TIMEOUT": 0}
                for item in items:
                    c[item["verdict"]] += 1
                return c

            return 200, {}, {
                "pending_count": 0,
                "by_traffic_type": {
                    "read": {"total_compared": len(read_items), "verdicts": _counts(read_items)},
                    "write": {"total_compared": len(write_items), "verdicts": _counts(write_items)},
                },
            }

        if url.endswith("/report"):
            mismatches = [v for v in verdicts.values() if v["verdict"] == "BUSINESS_MISMATCH"]
            return 200, {}, {"mismatch_count": len(mismatches), "mismatches": mismatches}

        raise AssertionError(f"Unexpected URL: {method} {url}")

    monkeypatch.setattr(e2e_mod, "reset_via_http", fake_reset_via_http)
    monkeypatch.setattr(e2e_mod, "http_json", fake_http_json)
    monkeypatch.setattr(e2e_mod, "query_mapped_candidate_id", lambda pid: id_map[pid])
    monkeypatch.setattr(e2e_mod, "query_shadow_db_in_container", lambda cid: shadow_db_state.get(cid))
    monkeypatch.setattr(e2e_mod.time, "sleep", lambda _sec: None)

    summary = e2e_mod.run_regression()
    assert summary["positive_read_count"] >= 2
    assert summary["positive_write_count"] == 3  # POST -> PUT -> DELETE
    assert summary["negative_mismatch_count"] >= 3  # HTTP, DB, Side-Effect
    assert any(c[0] == "RESET_DB" for c in calls)
    assert any(c[1].endswith("/_mock/behavior") and c[2] == {"mode": "db_mismatch"} for c in calls)
    assert any(c[1].endswith("/_mock/behavior") and c[2] == {"mode": "side_effect_mismatch"} for c in calls)


def test_flush_expired_pending_preserves_write_traffic_type_without_event_type(tmp_path: Path, monkeypatch) -> None:
    report_path = tmp_path / "diff-results.jsonl"
    monkeypatch.setenv("REPORT_PATH", str(report_path))
    monkeypatch.setenv("JOIN_TTL_SECONDS", "0")
    diff_mod = _load_module("diff_engine_t05_timeout_write", "diff-engine/app.py")
    client = TestClient(diff_mod.app)

    assert client.post("/reset").status_code == 200

    # Send a write-topic message WITHOUT event_type so classification relies on entry["traffic_type"]
    raw_msg = json.dumps(
        {
            "role": "primary",
            "request": {"uri": "/legacy/api/orders", "headers": {"x-request-id": "w-timeout-no-event-type"}},
            "response": {"status": 200, "body": json.dumps({"orderId": "10099"})},
            "latency": 10.0,
        }
    ).encode("utf-8")
    diff_mod._handle_kafka_message("shadow-diff-write-primary", raw_msg)
    diff_mod._flush_expired_pending()

    stats = client.get("/stats").json()
    assert stats["pending_count"] == 0
    assert stats["by_traffic_type"]["write"]["verdicts"]["SHADOW_MISSING_OR_TIMEOUT"] == 1
    assert stats["by_traffic_type"]["read"]["verdicts"]["SHADOW_MISSING_OR_TIMEOUT"] == 0

    results = client.get("/results?traffic_type=write&verdict=SHADOW_MISSING_OR_TIMEOUT").json()
    assert results["count"] == 1
    assert results["results"][0]["request_id"] == "w-timeout-no-event-type"
    assert results["results"][0]["traffic_type"] == "write"
