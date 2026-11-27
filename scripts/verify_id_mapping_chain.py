#!/usr/bin/env python3
"""E2E verification script for Ticket 03: ID Mapping & State Chain (POST -> PUT -> DELETE)."""

import json
import sqlite3
import subprocess
import sys
import time
import urllib.request

from scripts.init_shadow_db import reset_via_http

APISIX_BASE = "http://127.0.0.1:9080"
PRIMARY_ADMIN = "http://127.0.0.1:18081"
SPRINGBOOT_ADMIN = "http://127.0.0.1:18082"
DIFF_ENGINE_ADMIN = "http://127.0.0.1:18083"
SHADOW_CONTAINER = "poc-springboot"
SHADOW_DB_IN_CONTAINER = "/data/shadow/orders.db"
ID_MAPPING_DB_IN_CONTAINER = "/data/worker/id_mapping.db"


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
    print("Waiting for APISIX, Primary, Candidate, and Diff Engine...")
    for _ in range(45):
        try:
            s1, _, _ = http_json(f"{SPRINGBOOT_ADMIN}/_mock/stats")
            s2, _, _ = http_json(f"{DIFF_ENGINE_ADMIN}/stats")
            s3, _, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/warmup")
            if s1 == 200 and s2 == 200 and s3 == 200:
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


def run_verification() -> None:
    wait_for_services()

    print("\n[1] Resetting Primary DB, Candidate Shadow DB, and Diff Engine...")
    reset_res = reset_via_http(PRIMARY_ADMIN, SPRINGBOOT_ADMIN)
    assert reset_res["primary"]["count"] == reset_res["candidate"]["count"] >= 1
    http_json(f"{SPRINGBOOT_ADMIN}/_mock/reset", method="POST")
    http_json(f"{DIFF_ENGINE_ADMIN}/reset", method="POST")
    time.sleep(0.5)

    # Step 1: Collection POST -> auto-incremented IDs on Primary & Candidate
    print("\n[2] Sending POST /legacy/api/orders (auto-incremented ID creation)...")
    create_payload = {
        "customerName": "E2E-Chain-User",
        "amount": 1500,
        "tax": 75,
        "total": 1575,
        "status": "CREATED",
        "items": [{"sku": "SKU-CHAIN", "qty": 3, "price": 500}],
    }
    status, headers, post_body = http_json(f"{APISIX_BASE}/legacy/api/orders", method="POST", body=create_payload)
    assert status == 200
    primary_id = str(post_body["orderId"])
    post_req_id = headers["x-request-id"]

    post_verdict = wait_for_verdict(post_req_id)
    assert post_verdict["verdict"] in ("EXACT_MATCH", "NOISE_ONLY_DIFF"), post_verdict

    candidate_id = query_mapped_candidate_id(primary_id)
    assert primary_id != candidate_id, f"Expected primary_id != candidate_id, got {primary_id}"
    shadow_after_post = query_shadow_db_in_container(candidate_id)
    assert shadow_after_post is not None and shadow_after_post["total"] == 1575
    assert shadow_after_post["status"] == "CREATED"
    print(f"  PASS: POST primary_id={primary_id}, candidate_id={candidate_id}, verdict={post_verdict['verdict']}")

    # Step 2: PUT with primary_id in URI and orderId in body
    print(f"\n[3] Sending PUT /legacy/api/orders/{primary_id} (orderId={primary_id} in body)...")
    put_payload = {
        "orderId": primary_id,
        "customerName": "E2E-Chain-User",
        "amount": 2200,
        "tax": 110,
        "total": 2310,
        "status": "PAID",
        "items": [{"sku": "SKU-CHAIN", "qty": 2, "price": 1100}],
    }
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/{primary_id}", method="PUT", body=put_payload)
    assert status == 200
    put_req_id = headers["x-request-id"]

    put_verdict = wait_for_verdict(put_req_id)
    assert put_verdict["verdict"] in ("EXACT_MATCH", "NOISE_ONLY_DIFF"), put_verdict

    shadow_after_put = query_shadow_db_in_container(candidate_id)
    assert shadow_after_put is not None and shadow_after_put["total"] == 2310
    assert shadow_after_put["status"] == "PAID"
    print(f"  PASS: PUT candidate_id={candidate_id} updated, verdict={put_verdict['verdict']}")

    # Step 3: DELETE with primary_id in URI
    print(f"\n[4] Sending DELETE /legacy/api/orders/{primary_id}...")
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/{primary_id}", method="DELETE")
    assert status == 200
    del_req_id = headers["x-request-id"]

    del_verdict = wait_for_verdict(del_req_id)
    assert del_verdict["verdict"] in ("EXACT_MATCH", "NOISE_ONLY_DIFF"), del_verdict

    shadow_after_del = query_shadow_db_in_container(candidate_id)
    assert shadow_after_del is None, f"Expected Candidate Shadow DB row deleted, got {shadow_after_del}"
    print(f"  PASS: DELETE candidate_id={candidate_id} removed, verdict={del_verdict['verdict']}")

    _, _, sb_stats = http_json(f"{SPRINGBOOT_ADMIN}/_mock/stats")
    assert sb_stats["write_requests"] == 0, f"Unexpected direct shadow writes: {sb_stats}"
    print(f"\nALL ID MAPPING & STATE CHAIN E2E CHECKS PASSED! (replayed_writes={sb_stats['replayed_write_requests']})")


if __name__ == "__main__":
    try:
        run_verification()
    except Exception as exc:
        print(f"\nFAILED: {exc}", file=sys.stderr)
        sys.exit(1)
