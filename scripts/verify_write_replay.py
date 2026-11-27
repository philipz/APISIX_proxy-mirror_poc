#!/usr/bin/env python3
"""E2E verification script for Ticket 02: Shadow DB + Write Replay Worker + Write Diff Engine."""

import json
import sys
import time
import urllib.request

from scripts.init_shadow_db import reset_via_http

APISIX_BASE = "http://127.0.0.1:9080"
PRIMARY_ADMIN = "http://127.0.0.1:18081"
SPRINGBOOT_ADMIN = "http://127.0.0.1:18082"
DIFF_ENGINE_ADMIN = "http://127.0.0.1:18083"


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
                time.sleep(2)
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
    raise AssertionError(f"Timed out waiting for write diff verdict for request_id={req_id}")


def run_verification() -> None:
    wait_for_services()

    print("\n[1] Resetting Primary DB & Candidate Shadow DB to identical baseline...")
    reset_res = reset_via_http(PRIMARY_ADMIN, SPRINGBOOT_ADMIN)
    assert reset_res["primary"]["count"] == reset_res["candidate"]["count"] >= 1
    http_json(f"{SPRINGBOOT_ADMIN}/_mock/reset", method="POST")
    http_json(f"{DIFF_ENGINE_ADMIN}/reset", method="POST")
    time.sleep(0.5)
    print(f"  PASS: baseline_count={reset_res['primary']['count']}")

    order_id = f"e2e-{int(time.time())}"

    print(f"\n[2] Sending POST /legacy/api/orders/{order_id} (expect EXACT_MATCH)...")
    post_payload = {
        "customerName": f"Customer-{order_id}",
        "amount": 1500,
        "tax": 75,
        "total": 1575,
        "status": "CREATED",
        "items": [{"sku": "SKU-02", "qty": 3, "price": 500}],
    }
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/{order_id}", method="POST", body=post_payload)
    assert status == 200
    post_req_id = headers["x-request-id"]
    post_verdict = wait_for_verdict(post_req_id)
    assert post_verdict["verdict"] == "EXACT_MATCH", f"Expected EXACT_MATCH, got {post_verdict}"
    print(f"  PASS: POST req_id={post_req_id}, verdict={post_verdict['verdict']}")

    print(f"\n[3] Sending PUT /legacy/api/orders/{order_id} (expect EXACT_MATCH)...")
    put_payload = {
        "customerName": f"Customer-{order_id}",
        "amount": 2000,
        "tax": 100,
        "total": 2100,
        "status": "PAID",
        "items": [{"sku": "SKU-02", "qty": 4, "price": 500}],
    }
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/{order_id}", method="PUT", body=put_payload)
    assert status == 200
    put_req_id = headers["x-request-id"]
    put_verdict = wait_for_verdict(put_req_id)
    assert put_verdict["verdict"] == "EXACT_MATCH", f"Expected EXACT_MATCH, got {put_verdict}"
    print(f"  PASS: PUT req_id={put_req_id}, verdict={put_verdict['verdict']}")

    print(f"\n[4] Injecting Candidate mismatch mode and sending PUT /legacy/api/orders/{order_id} (expect BUSINESS_MISMATCH)...")
    http_json(f"{SPRINGBOOT_ADMIN}/_mock/behavior", method="POST", body={"mode": "mismatch"})
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/{order_id}", method="PUT", body=put_payload)
    assert status == 200
    mismatch_req_id = headers["x-request-id"]
    mismatch_verdict = wait_for_verdict(mismatch_req_id)
    assert mismatch_verdict["verdict"] == "BUSINESS_MISMATCH", f"Expected BUSINESS_MISMATCH, got {mismatch_verdict}"
    assert mismatch_verdict.get("diff") and "values_changed" in mismatch_verdict["diff"], mismatch_verdict
    print(f"  PASS: Mismatch req_id={mismatch_req_id}, diff={mismatch_verdict['diff']}")

    print(f"\n[5] Injecting Candidate error mode and sending PUT /legacy/api/orders/{order_id} (expect HTTP status BUSINESS_MISMATCH)...")
    http_json(f"{SPRINGBOOT_ADMIN}/_mock/behavior", method="POST", body={"mode": "error"})
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/{order_id}", method="PUT", body=put_payload)
    assert status == 200
    err_req_id = headers["x-request-id"]
    err_verdict = wait_for_verdict(err_req_id)
    assert err_verdict["verdict"] == "BUSINESS_MISMATCH", f"Expected BUSINESS_MISMATCH, got {err_verdict}"
    assert err_verdict.get("traffic_type") == "write", err_verdict
    assert "root['http_status']" in err_verdict.get("diff", {}).get("values_changed", {}), err_verdict
    print(f"  PASS: Status mismatch req_id={err_req_id}, diff={err_verdict['diff']}")

    http_json(f"{SPRINGBOOT_ADMIN}/_mock/behavior", method="POST", body={"mode": "match"})

    _, _, sb_stats = http_json(f"{SPRINGBOOT_ADMIN}/_mock/stats")
    assert sb_stats["write_requests"] == 0, f"Unexpected direct shadow writes: {sb_stats}"
    assert sb_stats["replayed_write_requests"] >= 4, f"Expected >= 4 replayed writes: {sb_stats}"
    print(f"  PASS: write_requests={sb_stats['write_requests']}, replayed_write_requests={sb_stats['replayed_write_requests']}")

    print("\nALL WRITE REPLAY E2E CHECKS PASSED!")


if __name__ == "__main__":
    try:
        run_verification()
    except Exception as exc:
        print(f"\nFAILED: {exc}", file=sys.stderr)
        sys.exit(1)
