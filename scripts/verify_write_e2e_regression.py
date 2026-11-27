#!/usr/bin/env python3
"""One-click E2E regression script for Ticket 05: READ/WRITE Diff Metrics & 3D Write Verification."""

import json
import subprocess
import sys
import time
import urllib.request

from scripts.init_shadow_db import reset_via_http

APISIX_BASE = "http://127.0.0.1:9080"
PRIMARY_ADMIN = "http://127.0.0.1:18081"
SPRINGBOOT_ADMIN = "http://127.0.0.1:18082"
DIFF_ENGINE_ADMIN = "http://127.0.0.1:18083"
SIDE_EFFECTS_ADMIN = "http://127.0.0.1:18084"
SHADOW_CONTAINER = "poc-springboot"
SHADOW_DB_IN_CONTAINER = "/data/shadow/orders.db"
ID_MAPPING_DB_IN_CONTAINER = "/data/worker/id_mapping.db"


def http_json(url: str, method: str = "GET", body: dict | None = None) -> tuple[int, dict, dict]:
    """Send an HTTP request and return (status_code, lowercased_headers, parsed_json)."""
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=10) as resp:
        raw = resp.read().decode("utf-8")
        resp_headers = {k.lower(): v for k, v in resp.headers.items()}
        parsed = json.loads(raw) if raw else {}
        return resp.status, resp_headers, parsed


def wait_for_services() -> None:
    """Wait until APISIX, Primary, Candidate, Side-Effects, and Diff Engine are ready."""
    print("Waiting for APISIX, Primary, Candidate, Side-Effects, and Diff Engine...")
    for _ in range(45):
        try:
            s1, _, _ = http_json(f"{SPRINGBOOT_ADMIN}/_mock/stats")
            s2, _, _ = http_json(f"{DIFF_ENGINE_ADMIN}/stats")
            s3, _, _ = http_json(f"{SIDE_EFFECTS_ADMIN}/_side-effects/stats")
            s4, _, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/warmup")
            if s1 == 200 and s2 == 200 and s3 == 200 and s4 == 200:
                time.sleep(1)
                return
        except Exception:
            time.sleep(2)
    raise RuntimeError("Services did not become ready in time.")


def wait_for_verdict(req_id: str, timeout_sec: float = 15.0) -> dict:
    """Poll Diff Engine /results until a verdict for req_id is recorded."""
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        _, _, res = http_json(f"{DIFF_ENGINE_ADMIN}/results?limit=200")
        for item in res.get("results", []):
            if item.get("request_id") == req_id:
                return item
        time.sleep(0.3)
    raise AssertionError(f"Timed out waiting for diff verdict for request_id={req_id}")


def query_shadow_db_in_container(order_id: str) -> dict | None:
    """Query Candidate Shadow DB inside container to verify state at each lifecycle step."""
    py_code = (
        "import json, sqlite3; "
        f"conn = sqlite3.connect({SHADOW_DB_IN_CONTAINER!r}); "
        "row = conn.execute('SELECT order_id, customer_name, amount, tax, total, status FROM orders WHERE order_id = ?', "
        f"({order_id!r},)).fetchone(); "
        "print(json.dumps(None if row is None else {"
        "'order_id': row[0], 'customer_name': row[1], 'amount': row[2], 'tax': row[3], 'total': row[4], 'status': row[5]}))"
    )
    out = subprocess.check_output(
        ["docker", "exec", SHADOW_CONTAINER, "python", "-c", py_code],
        text=True,
    ).strip()
    return json.loads(out)


def query_mapped_candidate_id(primary_id: str) -> str:
    """Query id_mapping.db inside write-replay-worker container."""
    py_code = (
        "import sqlite3; "
        f"conn = sqlite3.connect({ID_MAPPING_DB_IN_CONTAINER!r}); "
        "row = conn.execute('SELECT candidate_id FROM id_mappings WHERE primary_id = ?', "
        f"({primary_id!r},)).fetchone(); "
        "print('' if row is None else row[0])"
    )
    out = subprocess.check_output(
        ["docker", "exec", "poc-write-replay-worker", "python", "-c", py_code],
        text=True,
    ).strip()
    assert out, f"No candidate_id mapping found for primary_id={primary_id}"
    return out


def _set_behavior(mode: str) -> None:
    status, _, resp = http_json(f"{SPRINGBOOT_ADMIN}/_mock/behavior", method="POST", body={"mode": mode})
    assert status == 200 and resp.get("mode") == mode, resp


def _reset_baseline() -> None:
    print("\n[1] Resetting Primary DB, Candidate Shadow DB, Mock Behavior, Side-Effects, and Diff Engine...")
    reset_res = reset_via_http(PRIMARY_ADMIN, SPRINGBOOT_ADMIN)
    assert reset_res["primary"]["count"] == reset_res["candidate"]["count"] >= 1
    http_json(f"{SPRINGBOOT_ADMIN}/_mock/reset", method="POST")
    http_json(f"{SIDE_EFFECTS_ADMIN}/_side-effects/reset", method="POST")
    http_json(f"{DIFF_ENGINE_ADMIN}/reset", method="POST")
    time.sleep(0.5)


def _run_positive_cases() -> tuple[int, int]:
    print("\n[2] Running positive cases: READ (match + noise) and WRITE chain (POST -> PUT -> DELETE)...")
    read_count = 0
    write_count = 0

    # READ exact match
    _set_behavior("match")
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/1001")
    assert status == 200
    v_read_exact = wait_for_verdict(headers["x-request-id"])
    assert v_read_exact["traffic_type"] == "read"
    assert v_read_exact["verdict"] == "EXACT_MATCH", v_read_exact
    read_count += 1

    # READ noise-only diff
    _set_behavior("noise")
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/1001")
    assert status == 200
    v_read_noise = wait_for_verdict(headers["x-request-id"])
    assert v_read_noise["traffic_type"] == "read"
    assert v_read_noise["verdict"] == "NOISE_ONLY_DIFF", v_read_noise
    read_count += 1

    # Restore match for WRITE chain
    _set_behavior("match")

    # POST
    create_payload = {
        "customerName": "E2E-Regression-User",
        "amount": 1500,
        "tax": 75,
        "total": 1575,
        "status": "CREATED",
        "items": [{"sku": "SKU-E2E", "qty": 3, "price": 500}],
    }
    status, headers, post_body = http_json(f"{APISIX_BASE}/legacy/api/orders", method="POST", body=create_payload)
    assert status == 200
    primary_id = str(post_body["orderId"])
    post_verdict = wait_for_verdict(headers["x-request-id"])
    assert post_verdict["traffic_type"] == "write"
    assert post_verdict["verdict"] in ("EXACT_MATCH", "NOISE_ONLY_DIFF"), post_verdict
    candidate_id = query_mapped_candidate_id(primary_id)
    shadow_after_post = query_shadow_db_in_container(candidate_id)
    assert shadow_after_post is not None and shadow_after_post["total"] == 1575
    write_count += 1

    # PUT
    put_payload = {
        "orderId": primary_id,
        "customerName": "E2E-Regression-User",
        "amount": 2200,
        "tax": 110,
        "total": 2310,
        "status": "PAID",
        "items": [{"sku": "SKU-E2E", "qty": 2, "price": 1100}],
    }
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/{primary_id}", method="PUT", body=put_payload)
    assert status == 200
    put_verdict = wait_for_verdict(headers["x-request-id"])
    assert put_verdict["traffic_type"] == "write"
    assert put_verdict["verdict"] in ("EXACT_MATCH", "NOISE_ONLY_DIFF"), put_verdict
    shadow_after_put = query_shadow_db_in_container(candidate_id)
    assert shadow_after_put is not None and shadow_after_put["total"] == 2310
    assert shadow_after_put["status"] == "PAID"
    write_count += 1

    # DELETE
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/{primary_id}", method="DELETE")
    assert status == 200
    del_verdict = wait_for_verdict(headers["x-request-id"])
    assert del_verdict["traffic_type"] == "write"
    assert del_verdict["verdict"] in ("EXACT_MATCH", "NOISE_ONLY_DIFF"), del_verdict
    assert query_shadow_db_in_container(candidate_id) is None
    write_count += 1

    print(f"  PASS: {read_count} READ + {write_count} WRITE (POST -> PUT -> DELETE) positive cases passed.")
    return read_count, write_count


def _run_negative_cases() -> tuple[int, int]:
    print("\n[3] Running negative cases: HTTP mismatch, DB state mismatch, and Side-Effect mismatch...")
    neg_read = 0
    neg_write = 0

    # 1. HTTP mismatch (READ + WRITE)
    _set_behavior("mismatch")
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/1001")
    assert status == 200
    v_read_mismatch = wait_for_verdict(headers["x-request-id"])
    assert v_read_mismatch["traffic_type"] == "read"
    assert v_read_mismatch["verdict"] == "BUSINESS_MISMATCH", v_read_mismatch
    neg_read += 1

    status, headers, _ = http_json(
        f"{APISIX_BASE}/legacy/api/orders",
        method="POST",
        body={"customerName": "Neg-HTTP", "amount": 1000, "tax": 50, "total": 1050, "status": "CREATED"},
    )
    assert status == 200
    v_http_mismatch = wait_for_verdict(headers["x-request-id"])
    assert v_http_mismatch["traffic_type"] == "write"
    assert v_http_mismatch["verdict"] == "BUSINESS_MISMATCH", v_http_mismatch
    assert "root['http']" in json.dumps(v_http_mismatch.get("diff") or {}), v_http_mismatch
    neg_write += 1

    # 2. DB state mismatch only
    _set_behavior("db_mismatch")
    status, headers, _ = http_json(
        f"{APISIX_BASE}/legacy/api/orders",
        method="POST",
        body={"customerName": "Neg-DB", "amount": 2000, "tax": 100, "total": 2100, "status": "CREATED"},
    )
    assert status == 200
    v_db_mismatch = wait_for_verdict(headers["x-request-id"])
    assert v_db_mismatch["traffic_type"] == "write"
    assert v_db_mismatch["verdict"] == "BUSINESS_MISMATCH", v_db_mismatch
    db_diff_str = json.dumps(v_db_mismatch.get("diff") or {})
    assert "root['db']" in db_diff_str, v_db_mismatch
    assert "root['http']" not in db_diff_str, v_db_mismatch
    assert "root['side_effects']" not in db_diff_str, v_db_mismatch
    neg_write += 1

    # 3. Side-effect mismatch only
    _set_behavior("side_effect_mismatch")
    status, headers, _ = http_json(
        f"{APISIX_BASE}/legacy/api/orders",
        method="POST",
        body={"customerName": "Neg-SE", "amount": 2500, "tax": 125, "total": 2625, "status": "CREATED"},
    )
    assert status == 200
    v_se_mismatch = wait_for_verdict(headers["x-request-id"])
    assert v_se_mismatch["traffic_type"] == "write"
    assert v_se_mismatch["verdict"] == "BUSINESS_MISMATCH", v_se_mismatch
    se_diff_str = json.dumps(v_se_mismatch.get("diff") or {})
    assert "root['side_effects']" in se_diff_str, v_se_mismatch
    assert "root['http']" not in se_diff_str, v_se_mismatch
    assert "root['db']" not in se_diff_str, v_se_mismatch
    neg_write += 1

    _set_behavior("match")
    print(f"  PASS: {neg_read} READ + {neg_write} WRITE negative mismatch cases caught.")
    return neg_read, neg_write


def _verify_stats_and_report(
    pos_read: int, pos_write: int, neg_read: int, neg_write: int
) -> dict:
    print("\n[4] Verifying Diff Engine /stats, /results, /report, and side-effect/shadow isolation...")
    _, _, stats = http_json(f"{DIFF_ENGINE_ADMIN}/stats")
    by_type = stats["by_traffic_type"]
    read_stats = by_type["read"]
    write_stats = by_type["write"]

    assert read_stats["total_compared"] == pos_read + neg_read, stats
    assert read_stats["verdicts"]["EXACT_MATCH"] + read_stats["verdicts"]["NOISE_ONLY_DIFF"] == pos_read, stats
    assert read_stats["verdicts"]["BUSINESS_MISMATCH"] == neg_read, stats

    assert write_stats["total_compared"] == pos_write + neg_write, stats
    assert write_stats["verdicts"]["EXACT_MATCH"] + write_stats["verdicts"]["NOISE_ONLY_DIFF"] == pos_write, stats
    assert write_stats["verdicts"]["BUSINESS_MISMATCH"] == neg_write, stats

    _, _, report = http_json(f"{DIFF_ENGINE_ADMIN}/report")
    assert report["mismatch_count"] == neg_read + neg_write, report

    _, _, sb_stats = http_json(f"{SPRINGBOOT_ADMIN}/_mock/stats")
    assert sb_stats["write_requests"] == 0, f"Unexpected direct shadow writes: {sb_stats}"

    _, _, se_stats = http_json(f"{SIDE_EFFECTS_ADMIN}/_side-effects/stats")
    assert se_stats["real_external_calls"] == 0, f"Unexpected real external calls: {se_stats}"

    return {
        "positive_read_count": pos_read,
        "positive_write_count": pos_write,
        "negative_mismatch_count": neg_read + neg_write,
        "stats": stats,
        "mismatch_count": report["mismatch_count"],
    }


def run_regression() -> dict:
    """Execute full E2E regression flow and return summary metrics."""
    wait_for_services()
    _reset_baseline()
    pos_read, pos_write = _run_positive_cases()
    neg_read, neg_write = _run_negative_cases()
    summary = _verify_stats_and_report(pos_read, pos_write, neg_read, neg_write)
    print("\nALL WRITE E2E REGRESSION CHECKS PASSED!")
    return summary


if __name__ == "__main__":
    try:
        run_regression()
    except Exception as exc:
        print(f"\nFAILED: {exc}", file=sys.stderr)
        sys.exit(1)
