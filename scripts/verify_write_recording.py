#!/usr/bin/env python3
"""Live E2E verification for Ticket 01: APISIX write recording & single-partition Kafka FIFO."""

import json
import re
import subprocess
import sys
import time
import urllib.request

APISIX_BASE = "http://127.0.0.1:9080"
SPRINGBOOT_ADMIN = "http://127.0.0.1:18082"
KAFKA_CONTAINER = "poc-kafka"
WRITE_TOPIC = "shadow-diff-write-requests"


def http_json(url: str, method: str = "GET", body: dict | None = None) -> tuple[int, dict, dict]:
    """Send an HTTP JSON request and return (status, lowercased headers, parsed body)."""
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=10) as resp:
        raw = resp.read().decode("utf-8")
        resp_headers = {k.lower(): v for k, v in resp.headers.items()}
        parsed = json.loads(raw) if raw else {}
        return resp.status, resp_headers, parsed


def parse_topic_partition_count(describe_output: str) -> int:
    """Extract PartitionCount from `kafka-topics.sh --describe` output."""
    match = re.search(r"PartitionCount:\s*(\d+)", describe_output)
    if not match:
        raise ValueError(f"PartitionCount not found in describe output: {describe_output!r}")
    return int(match.group(1))


def extract_request_id(record: dict) -> str:
    """Extract X-Request-Id (case-insensitive) from an APISIX kafka-logger record."""
    headers = record.get("request", {}).get("headers", {})
    for key, value in headers.items():
        if key.lower() == "x-request-id":
            return str(value)
    return ""


def validate_write_record(
    record: dict,
    expected_req_id: str,
    expected_method: str,
    expected_uri: str,
    expected_body_fragment: str,
) -> None:
    """Validate that a Kafka write-recording message contains all required request/response fields."""
    assert record.get("role") == "primary", f"Expected role='primary', got {record.get('role')!r}"

    req = record.get("request", {})
    resp = record.get("response", {})

    assert extract_request_id(record) == expected_req_id, (
        f"X-Request-Id mismatch: expected {expected_req_id!r}, got {extract_request_id(record)!r}"
    )
    assert req.get("method") == expected_method, (
        f"Method mismatch: expected {expected_method!r}, got {req.get('method')!r}"
    )
    assert req.get("uri") == expected_uri, (
        f"URI mismatch: expected {expected_uri!r}, got {req.get('uri')!r}"
    )
    assert req.get("headers"), "Request headers must be present"
    assert expected_body_fragment in str(req.get("body", "")), (
        f"Request body missing {expected_body_fragment!r}: {req.get('body')!r}"
    )
    assert resp.get("status") == 200, f"Expected response status 200, got {resp.get('status')!r}"
    assert resp.get("body"), "Primary response body must be recorded"


def verify_fifo_order(records: list[dict], expected_req_ids: list[str]) -> None:
    """Verify that records matching expected_req_ids appear in strict FIFO order."""
    expected_set = set(expected_req_ids)
    observed_ids = [rid for rec in records if (rid := extract_request_id(rec)) in expected_set]
    assert observed_ids == expected_req_ids, (
        f"FIFO order mismatch: expected {expected_req_ids}, observed {observed_ids}"
    )


def _describe_write_topic() -> str:
    proc = subprocess.run(
        [
            "docker",
            "exec",
            KAFKA_CONTAINER,
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--describe",
            "--topic",
            WRITE_TOPIC,
        ],
        capture_output=True,
        text=True,
        check=True,
    )
    return proc.stdout


def _consume_write_topic() -> list[dict]:
    proc = subprocess.run(
        [
            "docker",
            "exec",
            KAFKA_CONTAINER,
            "/opt/kafka/bin/kafka-console-consumer.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--topic",
            WRITE_TOPIC,
            "--from-beginning",
            "--timeout-ms",
            "5000",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    records: list[dict] = []
    for line in proc.stdout.splitlines():
        line = line.strip()
        if not line:
            continue
        try:
            records.append(json.loads(line))
        except json.JSONDecodeError:
            continue
    return records


def run_verification() -> None:
    """Run live Ticket 01 acceptance checks against the running Docker Compose stack."""
    print("[1/3] Checking Kafka topic single-partition configuration...")
    partition_count = parse_topic_partition_count(_describe_write_topic())
    assert partition_count == 1, f"Expected 1 partition on {WRITE_TOPIC}, got {partition_count}"
    print(f"  PASS: {WRITE_TOPIC} has PartitionCount={partition_count}")

    print("[2/3] Sending sequential POST/PUT/DELETE requests via APISIX...")
    http_json(f"{SPRINGBOOT_ADMIN}/_mock/reset", method="POST")

    run_tag = int(time.time() * 1000)
    sent: list[tuple[str, str, str, str]] = []
    for idx, method in enumerate(("POST", "PUT", "DELETE"), start=1):
        uri = f"/legacy/api/orders/{70000 + run_tag % 10000}"
        payload = {"runTag": run_tag, "seq": idx, "action": method.lower()}
        status, headers, resp_body = http_json(f"{APISIX_BASE}{uri}", method=method, body=payload)
        assert status == 200, f"Expected 200 for {method} {uri}, got {status}"
        req_id = headers.get("x-request-id", "")
        assert req_id, f"Missing X-Request-Id header on {method} {uri}"
        assert resp_body.get("ok") is True, f"Unexpected Primary response: {resp_body}"
        sent.append((req_id, method, uri, f'"seq": {idx}'))

    time.sleep(1.5)
    _, _, sb_stats = http_json(f"{SPRINGBOOT_ADMIN}/_mock/stats")
    assert sb_stats["write_requests"] == 0, f"Candidate received write requests: {sb_stats}"
    assert sb_stats["read_requests"] == 0, f"Candidate received read requests: {sb_stats}"
    print(f"  PASS: Primary handled 3 writes with X-Request-Id; Candidate read={sb_stats['read_requests']}, write={sb_stats['write_requests']}")

    print("[3/3] Consuming Kafka write-recording topic and verifying payload + FIFO order...")
    records = _consume_write_topic()
    by_id = {extract_request_id(rec): rec for rec in records if extract_request_id(rec)}
    for req_id, method, uri, body_fragment in sent:
        assert req_id in by_id, f"Missing Kafka record for X-Request-Id={req_id}"
        validate_write_record(by_id[req_id], req_id, method, uri, body_fragment)

    verify_fifo_order(records, [item[0] for item in sent])
    print("  PASS: All 3 write records complete and strictly FIFO-ordered.")
    print("\nTICKET 01 VERIFICATION PASSED!")


if __name__ == "__main__":
    try:
        run_verification()
    except Exception as exc:
        print(f"\nTICKET 01 VERIFICATION FAILED: {exc}", file=sys.stderr)
        sys.exit(1)
