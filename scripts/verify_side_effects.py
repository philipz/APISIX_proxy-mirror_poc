#!/usr/bin/env python3
"""E2E verification script for Ticket 04: Mock/No-Op Side-Effect Adapter & 3D Diff."""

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


def http_json(url: str, method: str = "GET", body: dict | None = None) -> tuple[int, dict, dict]:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=10) as resp:
        raw = resp.read().decode("utf-8")
        resp_headers = {k.lower(): v for k, v in resp.headers.items()}
        parsed = json.loads(raw) if raw else {}
        return resp.status, resp_headers, parsed


def wait_for_services() -> None:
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
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        _, _, res = http_json(f"{DIFF_ENGINE_ADMIN}/results?limit=100")
        for item in res.get("results", []):
            if item.get("request_id") == req_id:
                return item
        time.sleep(0.3)
    raise AssertionError(f"Timed out waiting for diff verdict for request_id={req_id}")


def query_shadow_db_in_container(order_id: str) -> dict | None:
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


def run_verification() -> None:
    wait_for_services()

    print("\n[1] Resetting Primary DB, Candidate Shadow DB, Side-Effects, and Diff Engine...")
    reset_res = reset_via_http(PRIMARY_ADMIN, SPRINGBOOT_ADMIN)
    assert reset_res["primary"]["count"] == reset_res["candidate"]["count"] >= 1
    http_json(f"{SPRINGBOOT_ADMIN}/_mock/reset", method="POST")
    http_json(f"{SIDE_EFFECTS_ADMIN}/_side-effects/reset", method="POST")
    http_json(f"{DIFF_ENGINE_ADMIN}/reset", method="POST")
    time.sleep(0.5)

    # Scenario 1: Matching write with side-effects -> EXACT_MATCH
    print("\n[2] Sending matching POST /legacy/api/orders with side effects...")
    create_payload = {
        "customerName": "E2E-SE-Match",
        "amount": 1800,
        "tax": 90,
        "total": 1890,
        "status": "CREATED",
        "items": [{"sku": "SKU-SE-1", "qty": 2, "price": 900}],
    }
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders", method="POST", body=create_payload)
    assert status == 200
    match_req_id = headers["x-request-id"]

    match_verdict = wait_for_verdict(match_req_id)
    assert match_verdict["verdict"] == "EXACT_MATCH", match_verdict

    _, _, se_match = http_json(f"{SIDE_EFFECTS_ADMIN}/_side-effects/{match_req_id}")
    assert len(se_match["primary"]) == 1, se_match
    assert len(se_match["candidate"]) == 1, se_match
    print(f"  PASS: Matching write captured primary & candidate side effects, verdict={match_verdict['verdict']}")

    # Scenario 2: side_effect_mismatch -> BUSINESS_MISMATCH with root['side_effects'] diff path
    print("\n[3] Injecting side_effect_mismatch on Candidate and sending POST /legacy/api/orders...")
    http_json(f"{SPRINGBOOT_ADMIN}/_mock/behavior", method="POST", body={"mode": "side_effect_mismatch"})
    mismatch_payload = {
        "customerName": "E2E-SE-Mismatch",
        "amount": 2500,
        "tax": 125,
        "total": 2625,
        "status": "CREATED",
        "items": [{"sku": "SKU-SE-2", "qty": 1, "price": 2500}],
    }
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders", method="POST", body=mismatch_payload)
    assert status == 200
    mismatch_req_id = headers["x-request-id"]

    mismatch_verdict = wait_for_verdict(mismatch_req_id)
    assert mismatch_verdict["verdict"] == "BUSINESS_MISMATCH", mismatch_verdict
    diff_str = json.dumps(mismatch_verdict.get("diff") or {})
    assert "root['side_effects']" in diff_str, mismatch_verdict
    assert "root['http']" not in diff_str, mismatch_verdict
    assert "root['db']" not in diff_str, mismatch_verdict

    # Candidate Shadow DB row still matches Primary amount/total/status (50002 since 2nd POST after reset)
    shadow_row = query_shadow_db_in_container("50002")
    assert shadow_row is not None and shadow_row["amount"] == 2500 and shadow_row["total"] == 2625, shadow_row
    print(f"  PASS: side_effect_mismatch caught by 3D diff ({mismatch_verdict['verdict']}) while HTTP & DB matched!")

    _, _, se_stats = http_json(f"{SIDE_EFFECTS_ADMIN}/_side-effects/stats")
    assert se_stats["real_external_calls"] == 0, f"Unexpected real external calls: {se_stats}"

    _, _, sb_stats = http_json(f"{SPRINGBOOT_ADMIN}/_mock/stats")
    assert sb_stats["write_requests"] == 0, f"Unexpected direct shadow writes: {sb_stats}"

    http_json(f"{SPRINGBOOT_ADMIN}/_mock/reset", method="POST")
    print(f"\nALL SIDE-EFFECT MOCK & 3D DIFF E2E CHECKS PASSED! (captured={se_stats['total_captured']}, real_calls=0)")


if __name__ == "__main__":
    try:
        run_verification()
    except Exception as exc:
        print(f"\nFAILED: {exc}", file=sys.stderr)
        sys.exit(1)
