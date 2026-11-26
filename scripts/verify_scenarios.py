#!/usr/bin/env python3
"""Automated verification script for APISIX Shadow Diff PoC scenarios 1-5."""

import json
import sys
import time
import urllib.error
import urllib.request

APISIX_BASE = "http://127.0.0.1:9080"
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


def http_raw(url: str, method: str = "GET") -> tuple[int, dict, str]:
    req = urllib.request.Request(url, method=method)
    with urllib.request.urlopen(req, timeout=10) as resp:
        resp_headers = {k.lower(): v for k, v in resp.headers.items()}
        return resp.status, resp_headers, resp.read().decode("utf-8")


def wait_for_services() -> None:
    print("Waiting for APISIX, mock-springboot, and diff-engine...")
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


def reset_all() -> None:
    http_json(f"{SPRINGBOOT_ADMIN}/_mock/reset", method="POST")
    http_json(f"{DIFF_ENGINE_ADMIN}/reset", method="POST")
    time.sleep(0.5)


def wait_for_verdict(req_id: str, timeout_sec: float = 10.0) -> dict:
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        _, _, res = http_json(f"{DIFF_ENGINE_ADMIN}/results?limit=100")
        for item in res.get("results", []):
            if item.get("request_id") == req_id:
                return item
        time.sleep(0.3)
    raise AssertionError(f"Timed out waiting for diff verdict for request_id={req_id}")


def run_scenarios() -> None:
    wait_for_services()

    # Scenario 1: Basic Equivalence (EXACT_MATCH)
    print("\n[Scenario 1] Basic JSON-to-JSON equivalence...")
    reset_all()
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/1001")
    assert status == 200, f"Expected 200, got {status}"
    req_id = headers.get("x-request-id")
    assert req_id, "Missing X-Request-Id header"
    verdict = wait_for_verdict(req_id)
    assert verdict["verdict"] == "EXACT_MATCH", f"Expected EXACT_MATCH, got {verdict}"
    print(f"  PASS: X-Request-Id={req_id}, verdict={verdict['verdict']}")

    # Scenario 2a: Noise-only formatting difference
    print("\n[Scenario 2a] Noise-only difference (numeric format)...")
    http_json(f"{SPRINGBOOT_ADMIN}/_mock/behavior", method="POST", body={"mode": "noise"})
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/1002")
    assert status == 200
    verdict = wait_for_verdict(headers["x-request-id"])
    assert verdict["verdict"] == "NOISE_ONLY_DIFF", f"Expected NOISE_ONLY_DIFF, got {verdict}"
    print(f"  PASS: verdict={verdict['verdict']}")

    # Scenario 2b: Business mismatch detection
    print("\n[Scenario 2b] Business mismatch detection...")
    http_json(f"{SPRINGBOOT_ADMIN}/_mock/behavior", method="POST", body={"mode": "mismatch"})
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/1003")
    assert status == 200
    verdict = wait_for_verdict(headers["x-request-id"])
    assert verdict["verdict"] == "BUSINESS_MISMATCH", f"Expected BUSINESS_MISMATCH, got {verdict}"
    print(f"  PASS: verdict={verdict['verdict']}, diff={verdict.get('diff')}")

    # Scenario 3: JSP HTML vs Spring Boot JSON semantic comparison
    print("\n[Scenario 3] JSP HTML vs Spring Boot JSON semantic comparison...")
    http_json(f"{SPRINGBOOT_ADMIN}/_mock/behavior", method="POST", body={"mode": "match"})
    status, headers, html_body = http_raw(f"{APISIX_BASE}/legacy/order/detail.jsp?id=1001")
    assert status == 200 and "<table" in html_body
    verdict = wait_for_verdict(headers["x-request-id"])
    assert verdict["verdict"] == "EXACT_MATCH", f"Expected EXACT_MATCH for HTML vs JSON, got {verdict}"
    print(f"  PASS: HTML-to-JSON verdict={verdict['verdict']}")

    # Scenario 4: Write safety guardrail (100 POST/PUT/DELETE requests, 0 shadow writes)
    print("\n[Scenario 4] Write safety guardrail (100 write requests, 0 shadow writes)...")
    reset_all()
    for i in range(100):
        method = ("POST", "PUT", "DELETE")[i % 3]
        s, h, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/{2000 + i}", method=method, body={"qty": 1})
        assert s == 200 and h.get("x-request-id")
    time.sleep(1.0)
    _, _, sb_stats = http_json(f"{SPRINGBOOT_ADMIN}/_mock/stats")
    _, _, de_stats = http_json(f"{DIFF_ENGINE_ADMIN}/stats")
    assert sb_stats["write_requests"] == 0, f"Shadow writes detected: {sb_stats}"
    assert de_stats["total_candidate"] == 0, f"Candidate logs leaked: {de_stats}"
    print(f"  PASS: write_requests={sb_stats['write_requests']}, candidate_logs={de_stats['total_candidate']}")

    # Scenario 5a: Candidate HTTP 500 isolation
    print("\n[Scenario 5a] Candidate HTTP 500 fault isolation...")
    reset_all()
    http_json(f"{SPRINGBOOT_ADMIN}/_mock/behavior", method="POST", body={"mode": "error"})
    status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/1005")
    assert status == 200, "Primary must still return HTTP 200 when Candidate returns 500"
    verdict = wait_for_verdict(headers["x-request-id"])
    assert verdict["verdict"] == "BUSINESS_MISMATCH" and verdict.get("candidate_status") == 500, verdict
    print(f"  PASS: Primary=200, Candidate=500 isolated, verdict={verdict['verdict']}")

    # Scenario 5b: Candidate slow response (5s > 2000ms mirror timeout) isolation
    print("\n[Scenario 5b] Candidate 5s slow response isolation...")
    http_json(f"{SPRINGBOOT_ADMIN}/_mock/behavior", method="POST", body={"mode": "slow", "delay_ms": 5000})
    t0 = time.time()
    status, _, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/1006")
    elapsed = time.time() - t0
    assert status == 200, f"Expected 200, got {status}"
    assert elapsed < 1.5, f"Primary request blocked by slow shadow! elapsed={elapsed:.2f}s"
    print(f"  PASS: Primary returned 200 in {elapsed:.3f}s despite 5s Candidate delay")

    # Correlation rate check (200 paired GET requests)
    print("\n[Correlation] Testing 200 GET requests for X-Request-Id pairing rate...")
    reset_all()
    for i in range(200):
        s, _, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/{3000 + i}")
        assert s == 200
    deadline = time.time() + 15
    while time.time() < deadline:
        _, _, st = http_json(f"{DIFF_ENGINE_ADMIN}/stats")
        if st["verdicts"]["EXACT_MATCH"] >= 200:
            break
        time.sleep(0.3)
    _, _, st = http_json(f"{DIFF_ENGINE_ADMIN}/stats")
    match_rate = st["verdicts"]["EXACT_MATCH"] / 200.0
    assert match_rate >= 0.995, f"Correlation rate below 99.5%: {st}"
    print(f"  PASS: 200/200 matched ({match_rate * 100:.1f}%), stats={st}")

    print("\nALL SCENARIOS PASSED!")


if __name__ == "__main__":
    try:
        run_scenarios()
    except Exception as exc:
        print(f"\nFAILED: {exc}", file=sys.stderr)
        sys.exit(1)
