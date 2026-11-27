#!/usr/bin/env python3
"""End-to-end verification for multi-partition Kafka + Redis + multi-replica Diff Engine."""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from dataclasses import dataclass
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
from typing import Any
import urllib.request
import uuid

_REPO_ROOT = str(Path(__file__).resolve().parent.parent)
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)

from scripts.init_shadow_db import reset_via_http  # noqa: E402

APISIX_BASE = os.getenv("APISIX_BASE", "http://127.0.0.1:9080")
PRIMARY_ADMIN = os.getenv("PRIMARY_ADMIN", "http://127.0.0.1:18081")
CANDIDATE_ADMIN = os.getenv("CANDIDATE_ADMIN", "http://127.0.0.1:18082")
SIDE_EFFECTS_ADMIN = os.getenv("SIDE_EFFECTS_ADMIN", "http://127.0.0.1:18084")
DIFF_ENGINE_REPLICAS: tuple[str, ...] = tuple(
    url.strip()
    for url in os.getenv(
        "DIFF_ENGINE_REPLICAS",
        "http://127.0.0.1:18083,http://127.0.0.1:18085",
    ).split(",")
    if url.strip()
)
DIFF_ENGINE_INSTANCE_IDS: tuple[str, ...] = tuple(
    inst.strip()
    for inst in os.getenv("DIFF_ENGINE_INSTANCE_IDS", "diff-engine-1,diff-engine-2").split(",")
    if inst.strip()
)
REPORTS_DIR = Path(os.getenv("REPORTS_DIR", str(Path(_REPO_ROOT) / "reports")))
KAFKA_CONTAINER = os.getenv("KAFKA_CONTAINER", "poc-kafka")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "apisix-shadow-diff-engine")
KAFKA_DIFF_PARTITIONS = int(
    os.getenv("KAFKA_DIFF_PARTITIONS", os.getenv("DIFF_TOPIC_PARTITIONS", "4"))
)

DIFF_TOPICS: tuple[str, ...] = (
    "shadow-diff-primary",
    "shadow-diff-candidate",
    "shadow-diff-write-primary",
    "shadow-diff-write-candidate",
)
WRITE_REQUESTS_TOPIC = "shadow-diff-write-requests"

_TOPIC_DESCRIBE_RE = re.compile(r"Topic:\s*(\S+).*?PartitionCount:\s*(\d+)")


@dataclass(frozen=True)
class ReplicaViews:
    """Bundled /stats and /report snapshots collected from all Diff Engine replicas."""

    stats: list[dict[str, Any]]
    reports: list[dict[str, Any]]


@dataclass(frozen=True)
class PrimaryProbe:
    """Observed Primary HTTP response status and latency under Candidate fault injection."""

    status: int
    elapsed_sec: float
    max_latency_sec: float = 1.5


def parse_kafka_topic_partitions(describe_output: str) -> dict[str, int]:
    """Parse `kafka-topics.sh --describe` output into a {topic: partition_count} mapping."""
    partitions: dict[str, int] = {}
    for line in describe_output.splitlines():
        match = _TOPIC_DESCRIBE_RE.search(line)
        if match:
            partitions[match.group(1)] = int(match.group(2))
    return partitions


def assert_kafka_partition_topology(
    topic_partitions: dict[str, int],
    expected_diff_partitions: int = KAFKA_DIFF_PARTITIONS,
) -> dict[str, int]:
    """Assert the 4 diff topics match expected_diff_partitions and write-requests has 1 partition."""
    summary: dict[str, int] = {}
    for topic in DIFF_TOPICS:
        actual = topic_partitions.get(topic)
        assert actual == expected_diff_partitions, (
            f"Kafka topic {topic!r} expected PartitionCount={expected_diff_partitions}, got {actual!r}"
        )
        summary[topic] = actual

    write_actual = topic_partitions.get(WRITE_REQUESTS_TOPIC)
    assert write_actual == 1, (
        f"Kafka topic {WRITE_REQUESTS_TOPIC!r} expected PartitionCount=1, got {write_actual!r}"
    )
    summary[WRITE_REQUESTS_TOPIC] = write_actual
    return summary


def parse_consumer_group_members(
    describe_output: str,
    topics: tuple[str, ...] = DIFF_TOPICS,
) -> dict[str, set[tuple[str, int]]]:
    """Parse `kafka-consumer-groups.sh --describe` into {consumer_id: {(topic, partition), ...}}."""
    target_topics = set(topics)
    members: dict[str, set[tuple[str, int]]] = {}
    for raw_line in describe_output.splitlines():
        parts = raw_line.split()
        if len(parts) < 7:
            continue
        topic = parts[1]
        if topic not in target_topics:
            continue
        try:
            partition = int(parts[2])
        except ValueError:
            continue
        consumer_id = parts[6]
        if not consumer_id or consumer_id == "-":
            continue
        members.setdefault(consumer_id, set()).add((topic, partition))
    return members


def assert_consumer_group_multi_member(
    members: dict[str, set[tuple[str, int]]],
    topics: tuple[str, ...] = DIFF_TOPICS,
    expected_partitions_per_topic: int = KAFKA_DIFF_PARTITIONS,
    min_members: int = 2,
) -> dict[str, Any]:
    """Assert >= min_members active consumers share all partitions across the diff topics."""
    active_members = {cid: assigned for cid, assigned in members.items() if assigned}
    assert len(active_members) >= min_members, (
        f"Expected at least {min_members} active diff-engine consumer members, "
        f"got {len(active_members)}: {active_members}"
    )

    covered_by_topic: dict[str, set[int]] = {topic: set() for topic in topics}
    for assigned in active_members.values():
        for topic, partition in assigned:
            if topic in covered_by_topic:
                covered_by_topic[topic].add(partition)

    for topic, assigned_parts in covered_by_topic.items():
        assert len(assigned_parts) == expected_partitions_per_topic, (
            f"Topic {topic!r} expected {expected_partitions_per_topic} assigned partitions, "
            f"got {len(assigned_parts)} ({sorted(assigned_parts)})"
        )

    partitions_per_member = {cid: len(assigned) for cid, assigned in sorted(active_members.items())}
    return {
        "active_members": len(active_members),
        "partitions_per_member": partitions_per_member,
        "total_assigned_partitions": sum(partitions_per_member.values()),
    }


def read_instance_verdict_ids(
    report_dir: Path,
    instance_ids: tuple[str, ...],
    expected_request_ids: set[str],
) -> dict[str, set[str]]:
    """Read per-instance JSONL report files and return matched request_ids from this run."""
    per_instance: dict[str, set[str]] = {inst: set() for inst in instance_ids}
    for inst in instance_ids:
        report_path = report_dir / f"diff-results-{inst}.jsonl"
        if not report_path.exists():
            continue
        with report_path.open("r", encoding="utf-8") as fp:
            for line in fp:
                line = line.strip()
                if not line:
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError:
                    continue
                req_id = record.get("request_id")
                if req_id in expected_request_ids:
                    per_instance[inst].add(req_id)
    return per_instance


def assert_multi_instance_verdict_distribution(
    per_instance_request_ids: dict[str, set[str]],
    expected_request_ids: set[str],
    min_active_instances: int = 2,
) -> dict[str, int]:
    """Assert multiple diff-engine instances emitted disjoint verdicts covering expected_request_ids."""
    counts = {inst: len(ids) for inst, ids in per_instance_request_ids.items()}
    active_instances = [inst for inst, count in counts.items() if count > 0]
    assert len(active_instances) >= min_active_instances, (
        f"Expected at least {min_active_instances} distinct diff-engine instances to emit verdicts, "
        f"got {counts}"
    )

    seen_global: set[str] = set()
    for inst, ids in per_instance_request_ids.items():
        overlap = seen_global & ids
        assert not overlap, (
            f"Duplicate request_id emitted by multiple instances (overlap on {inst}): {sorted(overlap)[:5]}"
        )
        seen_global |= ids

    missing = expected_request_ids - seen_global
    assert not missing, (
        f"Per-instance JSONL reports missing {len(missing)} request_ids out of {len(expected_request_ids)}: "
        f"{sorted(missing)[:5]}"
    )
    return counts


def assert_replica_views_consistent(views: ReplicaViews) -> None:
    """Assert that every Diff Engine replica returns identical /stats and /report views."""
    assert len(views.stats) >= 2, f"Expected at least 2 replicas for stats, got {len(views.stats)}"
    assert len(views.reports) >= 2, f"Expected at least 2 replicas for reports, got {len(views.reports)}"

    baseline_stats = views.stats[0]
    for idx, st in enumerate(views.stats[1:], start=2):
        assert st == baseline_stats, (
            f"Replica {idx} stats mismatch against replica 1: {st} != {baseline_stats}"
        )

    baseline_report = views.reports[0]
    for idx, rep in enumerate(views.reports[1:], start=2):
        assert rep == baseline_report, (
            f"Replica {idx} report mismatch against replica 1: {rep} != {baseline_report}"
        )


def assert_stats_zeroed(views: ReplicaViews) -> None:
    """Assert that all replicas report completely zeroed stats and empty reports after reset."""
    assert len(views.stats) >= 2, f"Expected at least 2 replicas for stats, got {len(views.stats)}"
    assert len(views.reports) >= 2, f"Expected at least 2 replicas for reports, got {len(views.reports)}"

    for idx, st in enumerate(views.stats, start=1):
        nonzero_fields = []
        for key in (
            "total_primary",
            "total_candidate",
            "total_write_primary",
            "total_write_candidate",
            "pending_count",
        ):
            if st.get(key, 0) != 0:
                nonzero_fields.append(f"{key}={st.get(key)}")
        for verdict, count in (st.get("verdicts") or {}).items():
            if count != 0:
                nonzero_fields.append(f"verdicts.{verdict}={count}")
        for ttype in ("read", "write"):
            t_stats = (st.get("by_traffic_type") or {}).get(ttype) or {}
            for key in ("total_primary", "total_candidate", "total_compared", "pending_count"):
                if t_stats.get(key, 0) != 0:
                    nonzero_fields.append(f"{ttype}.{key}={t_stats.get(key)}")
            for verdict, count in (t_stats.get("verdicts") or {}).items():
                if count != 0:
                    nonzero_fields.append(f"{ttype}.verdicts.{verdict}={count}")
        assert not nonzero_fields, f"Replica {idx} stats not zeroed after reset: {nonzero_fields}"

    for idx, rep in enumerate(views.reports, start=1):
        assert rep.get("mismatch_count", 0) == 0 and not rep.get("mismatches"), (
            f"Replica {idx} report not zeroed after reset: {rep}"
        )

    assert_replica_views_consistent(views)


def assert_scaling_verdicts(
    read_sent: int,
    write_sent: int,
    stats: dict[str, Any],
    results: list[dict[str, Any]],
    min_pairing_rate: float = 0.995,
) -> dict[str, Any]:
    """Assert pairing rates >= threshold, exact verdict counts, and 0 duplicate verdicts."""
    assert read_sent > 0 and write_sent > 0, f"Invalid counts: read={read_sent}, write={write_sent}"
    expected_total = read_sent + write_sent

    by_type = stats.get("by_traffic_type") or {}
    read_stats = by_type.get("read") or {}
    write_stats = by_type.get("write") or {}

    read_verdicts = read_stats.get("verdicts") or {}
    write_verdicts = write_stats.get("verdicts") or {}
    all_verdicts = stats.get("verdicts") or {}

    read_verdict_sum = sum(read_verdicts.values())
    write_verdict_sum = sum(write_verdicts.values())
    total_verdict_sum = sum(all_verdicts.values())

    assert stats.get("pending_count", 0) == 0, f"Expected pending_count == 0, got {stats}"
    assert total_verdict_sum == expected_total, (
        f"Total verdicts must be strictly equal to sent requests ({expected_total}), got {total_verdict_sum}: {stats}"
    )
    assert read_verdict_sum == read_sent, (
        f"Read verdicts must be strictly equal to read_sent ({read_sent}), got {read_verdict_sum}: {stats}"
    )
    assert write_verdict_sum == write_sent, (
        f"Write verdicts must be strictly equal to write_sent ({write_sent}), got {write_verdict_sum}: {stats}"
    )

    read_paired = read_verdicts.get("EXACT_MATCH", 0) + read_verdicts.get("NOISE_ONLY_DIFF", 0)
    write_paired = write_verdicts.get("EXACT_MATCH", 0) + write_verdicts.get("NOISE_ONLY_DIFF", 0)
    read_pairing_rate = read_paired / float(read_sent)
    write_pairing_rate = write_paired / float(write_sent)

    assert read_pairing_rate >= min_pairing_rate, (
        f"Read pairing rate {read_pairing_rate:.4f} below {min_pairing_rate:.4f}: {read_stats}"
    )
    assert write_pairing_rate >= min_pairing_rate, (
        f"Write pairing rate {write_pairing_rate:.4f} below {min_pairing_rate:.4f}: {write_stats}"
    )

    req_ids = [item.get("request_id") for item in results]
    unique_ids = set(req_ids)
    duplicate_count = len(req_ids) - len(unique_ids)
    assert duplicate_count == 0, (
        f"Duplicate verdicts detected in /results: total={len(req_ids)}, unique={len(unique_ids)}"
    )
    assert len(unique_ids) == expected_total, (
        f"Unique request_id count in /results must be strictly equal to {expected_total}, got {len(unique_ids)}"
    )

    return {
        "read_sent": read_sent,
        "write_sent": write_sent,
        "read_paired": read_paired,
        "write_paired": write_paired,
        "read_pairing_rate": read_pairing_rate,
        "write_pairing_rate": write_pairing_rate,
        "total_verdicts": total_verdict_sum,
        "unique_request_ids": len(unique_ids),
        "duplicate_verdicts": duplicate_count,
    }


def _assert_timeout_item(
    item: dict[str, Any],
    req_id: str,
    expected_uri_fragment: str,
    expected_traffic_type: str,
    context: str,
) -> None:
    """Assert a single timeout verdict record matches request_id, traffic_type, verdict, and URI."""
    assert item.get("request_id") == req_id, f"{context} request_id mismatch: {item}"
    assert item.get("traffic_type") == expected_traffic_type, f"{context} traffic_type mismatch: {item}"
    assert item.get("verdict") == "SHADOW_MISSING_OR_TIMEOUT", f"{context} verdict mismatch: {item}"
    assert expected_uri_fragment in str(item.get("uri", "")), (
        f"{context} timeout URI {item.get('uri')!r} missing expected fragment {expected_uri_fragment!r}"
    )


def assert_timeout_isolation(
    req_id: str,
    expected_uri_fragment: str,
    expected_traffic_type: str,
    primary_probe: PrimaryProbe,
    views: ReplicaViews,
    replica_timeout_results: list[dict[str, Any]],
) -> None:
    """Assert Primary is unaffected by Candidate delay and cluster emits exactly 1 timeout verdict."""
    assert primary_probe.status == 200, f"Primary must return HTTP 200, got {primary_probe.status}"
    assert primary_probe.elapsed_sec < primary_probe.max_latency_sec, (
        f"Primary latency {primary_probe.elapsed_sec:.3f}s exceeded "
        f"{primary_probe.max_latency_sec:.3f}s threshold"
    )

    assert_replica_views_consistent(views)

    other_type = "write" if expected_traffic_type == "read" else "read"
    st = views.stats[0]
    assert st.get("pending_count", 0) == 0, f"Expected pending_count == 0 after timeout, got {st}"
    assert st["verdicts"]["SHADOW_MISSING_OR_TIMEOUT"] == 1, (
        f"Expected strictly 1 SHADOW_MISSING_OR_TIMEOUT across cluster, got {st}"
    )
    assert st["by_traffic_type"][expected_traffic_type]["verdicts"]["SHADOW_MISSING_OR_TIMEOUT"] == 1, st
    assert st["by_traffic_type"][other_type]["verdicts"]["SHADOW_MISSING_OR_TIMEOUT"] == 0, st

    for idx, res in enumerate(replica_timeout_results, start=1):
        items = res.get("results") or []
        assert res.get("count") == 1 and len(items) == 1, (
            f"Replica {idx} expected strictly 1 SHADOW_MISSING_OR_TIMEOUT result, got {res}"
        )
        _assert_timeout_item(
            items[0],
            req_id=req_id,
            expected_uri_fragment=expected_uri_fragment,
            expected_traffic_type=expected_traffic_type,
            context=f"Replica {idx} /results",
        )

    rep = views.reports[0]
    assert rep.get("mismatch_count") == 1 and len(rep.get("mismatches") or []) == 1, rep
    _assert_timeout_item(
        rep["mismatches"][0],
        req_id=req_id,
        expected_uri_fragment=expected_uri_fragment,
        expected_traffic_type=expected_traffic_type,
        context="/report mismatch",
    )


def http_json(url: str, method: str = "GET", body: dict | None = None) -> tuple[int, dict, dict]:
    """Send an HTTP request and return (status_code, lowercased_headers, parsed_json)."""
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Content-Type": "application/json"} if body is not None else {}
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    with urllib.request.urlopen(req, timeout=15) as resp:
        raw = resp.read().decode("utf-8")
        resp_headers = {k.lower(): v for k, v in resp.headers.items()}
        parsed = json.loads(raw) if raw else {}
        return resp.status, resp_headers, parsed


def http_raw(url: str, method: str = "GET") -> tuple[int, dict, str]:
    """Send an HTTP request and return (status_code, lowercased_headers, raw_body)."""
    req = urllib.request.Request(url, method=method)
    with urllib.request.urlopen(req, timeout=15) as resp:
        resp_headers = {k.lower(): v for k, v in resp.headers.items()}
        return resp.status, resp_headers, resp.read().decode("utf-8")


def fetch_kafka_topics_describe(kafka_container: str = KAFKA_CONTAINER) -> str:
    """Inspect live Kafka topic partition counts inside the Kafka container."""
    proc = subprocess.run(
        [
            "docker",
            "exec",
            kafka_container,
            "/opt/kafka/bin/kafka-topics.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--describe",
        ],
        text=True,
        check=True,
        capture_output=True,
    )
    return proc.stdout


def fetch_kafka_consumer_group_describe(
    group_id: str = KAFKA_GROUP_ID,
    kafka_container: str = KAFKA_CONTAINER,
) -> str:
    """Inspect live Kafka consumer group partition assignments inside the Kafka container."""
    proc = subprocess.run(
        [
            "docker",
            "exec",
            kafka_container,
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--describe",
            "--group",
            group_id,
        ],
        text=True,
        check=True,
        capture_output=True,
    )
    return proc.stdout


def _wait_for_consumer_group_ready(
    expected_diff_partitions: int,
    min_members: int = 2,
    timeout_sec: float = 20.0,
) -> dict[str, Any]:
    """Poll consumer group describe until all replicas hold active partition assignments."""
    deadline = time.time() + timeout_sec
    last_error: AssertionError | None = None
    while time.time() < deadline:
        raw = fetch_kafka_consumer_group_describe()
        members = parse_consumer_group_members(raw)
        try:
            return assert_consumer_group_multi_member(
                members,
                expected_partitions_per_topic=expected_diff_partitions,
                min_members=min_members,
            )
        except AssertionError as exc:
            last_error = exc
            time.sleep(1.0)
    assert last_error is not None
    raise last_error


def wait_for_services(replicas: tuple[str, ...] = DIFF_ENGINE_REPLICAS) -> None:
    """Wait until APISIX, Primary, Candidate, Side-Effects, and all Diff Engine replicas are ready."""
    print(f"Waiting for APISIX, upstreams, and {len(replicas)} Diff Engine replicas...")
    for _ in range(45):
        try:
            s_cand, _, _ = http_json(f"{CANDIDATE_ADMIN}/_mock/stats")
            s_se, _, _ = http_json(f"{SIDE_EFFECTS_ADMIN}/_side-effects/stats")
            replica_ok = all(http_json(f"{base}/stats")[0] == 200 for base in replicas)
            s_gw, _, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/warmup")
            if s_cand == 200 and s_se == 200 and replica_ok and s_gw == 200:
                time.sleep(2.0)
                return
        except Exception:
            time.sleep(2.0)
    raise RuntimeError("Services did not become ready in time.")


def _fetch_replica_views(replicas: tuple[str, ...]) -> ReplicaViews:
    stats_list = [http_json(f"{base}/stats")[2] for base in replicas]
    reports_list = [http_json(f"{base}/report?limit=500")[2] for base in replicas]
    return ReplicaViews(stats=stats_list, reports=reports_list)


def _reset_cluster(reset_replica_url: str, replicas: tuple[str, ...], reset_dbs: bool = False) -> None:
    if reset_dbs:
        reset_res = reset_via_http(PRIMARY_ADMIN, CANDIDATE_ADMIN)
        assert reset_res["primary"]["count"] == reset_res["candidate"]["count"] >= 1
    http_json(f"{CANDIDATE_ADMIN}/_mock/reset", method="POST")
    http_json(f"{SIDE_EFFECTS_ADMIN}/_side-effects/reset", method="POST")
    status, _, _ = http_json(f"{reset_replica_url}/reset", method="POST")
    assert status == 200, f"Reset failed on {reset_replica_url}: status={status}"
    time.sleep(0.5)
    assert_stats_zeroed(_fetch_replica_views(replicas))


def _send_read_request(kind: str, order_id: int) -> str:
    if kind == "json":
        status, headers, _ = http_json(f"{APISIX_BASE}/legacy/api/orders/{order_id}")
        assert status == 200, f"JSON read failed for order {order_id}: status={status}"
    else:
        status, headers, html_body = http_raw(f"{APISIX_BASE}/legacy/order/detail.jsp?id={order_id}")
        assert status == 200 and "<table" in html_body, f"JSP read failed for order {order_id}: status={status}"
    req_id = headers.get("x-request-id")
    assert req_id, f"Missing X-Request-Id for {kind} order {order_id}"
    return req_id


def _wait_for_verdict(replica_url: str, req_id: str, timeout_sec: float = 15.0) -> dict:
    """Poll Diff Engine /results until a verdict for req_id is recorded."""
    deadline = time.time() + timeout_sec
    while time.time() < deadline:
        _, _, res = http_json(f"{replica_url}/results?traffic_type=write&limit=200")
        for item in res.get("results", []):
            if item.get("request_id") == req_id:
                return item
        time.sleep(0.2)
    raise AssertionError(f"Timed out waiting for write diff verdict for request_id={req_id}")


def _send_and_verify_write(
    method: str,
    path: str,
    replica_url: str,
    body: dict[str, Any] | None = None,
) -> tuple[str, dict[str, Any]]:
    """Send a Write request via APISIX and wait for its matching write diff verdict."""
    status, headers, resp_body = http_json(f"{APISIX_BASE}{path}", method=method, body=body)
    req_id = headers.get("x-request-id")
    assert status == 200 and req_id, f"{method} {path} failed: status={status}"
    verdict = _wait_for_verdict(replica_url, req_id)
    assert verdict.get("traffic_type") == "write", verdict
    assert verdict.get("verdict") in ("EXACT_MATCH", "NOISE_ONLY_DIFF"), verdict
    return req_id, resp_body


def _send_write_chain(chain_idx: int, replica_url: str) -> list[str]:
    create_payload = {
        "customerName": f"MultiReplica-Chain-{chain_idx}",
        "amount": 1500 + chain_idx * 100,
        "tax": 75 + chain_idx * 5,
        "total": 1575 + chain_idx * 105,
        "status": "CREATED",
        "items": [{"sku": f"SKU-MR-{chain_idx}", "qty": 3, "price": 500}],
    }
    post_req_id, post_body = _send_and_verify_write(
        "POST", "/legacy/api/orders", replica_url, body=create_payload
    )
    primary_id = str(post_body["orderId"])

    put_payload = {
        "orderId": primary_id,
        "customerName": f"MultiReplica-Chain-{chain_idx}",
        "amount": 2200 + chain_idx * 100,
        "tax": 110 + chain_idx * 5,
        "total": 2310 + chain_idx * 105,
        "status": "PAID",
        "items": [{"sku": f"SKU-MR-{chain_idx}", "qty": 2, "price": 1100}],
    }
    put_req_id, _ = _send_and_verify_write(
        "PUT", f"/legacy/api/orders/{primary_id}", replica_url, body=put_payload
    )
    del_req_id, _ = _send_and_verify_write(
        "DELETE", f"/legacy/api/orders/{primary_id}", replica_url
    )
    return [post_req_id, put_req_id, del_req_id]


def _wait_until_settled(
    replica_url: str,
    expected_read: int,
    expected_write: int,
    timeout_sec: float = 30.0,
) -> dict:
    deadline = time.time() + timeout_sec
    last_stats: dict = {}
    while time.time() < deadline:
        _, _, st = http_json(f"{replica_url}/stats")
        last_stats = st
        read_cmp = st.get("by_traffic_type", {}).get("read", {}).get("total_compared", 0)
        write_cmp = st.get("by_traffic_type", {}).get("write", {}).get("total_compared", 0)
        if read_cmp >= expected_read and write_cmp >= expected_write and st.get("pending_count", 0) == 0:
            return st
        time.sleep(0.3)
    raise AssertionError(
        f"Timed out waiting for cluster verdicts (read={expected_read}, write={expected_write}): {last_stats}"
    )


def publish_unpaired_primary_event(
    req_id: str,
    uri: str,
    topic: str = "shadow-diff-primary",
    kafka_container: str = KAFKA_CONTAINER,
) -> None:
    """Publish a single-sided Primary event to Kafka without a Candidate counterpart."""
    payload = json.dumps(
        {
            "role": "primary",
            "request": {"uri": uri, "headers": {"x-request-id": req_id}},
            "response": {"status": 200, "body": json.dumps({"orderId": "9002", "amount": 1000})},
            "latency": 12.0,
        }
    )
    subprocess.run(
        [
            "docker",
            "exec",
            "-i",
            kafka_container,
            "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--topic",
            topic,
        ],
        input=f"{payload}\n",
        text=True,
        check=True,
        capture_output=True,
    )


def _wait_for_timeout_verdict(
    replica_url: str,
    timeout_sec: float = 30.0,
) -> dict:
    deadline = time.time() + timeout_sec
    last_stats: dict = {}
    while time.time() < deadline:
        _, _, st = http_json(f"{replica_url}/stats")
        last_stats = st
        if (
            st.get("verdicts", {}).get("SHADOW_MISSING_OR_TIMEOUT", 0) >= 1
            and st.get("pending_count", 0) == 0
        ):
            return st
        time.sleep(0.5)
    raise AssertionError(f"Timed out waiting for SHADOW_MISSING_OR_TIMEOUT verdict: {last_stats}")


def run_multi_replica_verification(
    read_json_count: int = 160,
    read_jsp_count: int = 50,
    write_chains: int = 1,
    concurrency: int = 8,
    replicas: tuple[str, ...] = DIFF_ENGINE_REPLICAS,
) -> dict[str, Any]:
    """Execute end-to-end multi-replica scaling, consistency, and timeout isolation checks."""
    assert len(replicas) >= 2, f"At least 2 Diff Engine replicas required, got {replicas}"
    wait_for_services(replicas)

    # Phase 0: Pre-flight Kafka partition topology & multi-member consumer group assignment
    print(
        f"\n[0] Verifying live Kafka partition topology (diff={KAFKA_DIFF_PARTITIONS}, write-requests=1) "
        f"and consumer group '{KAFKA_GROUP_ID}' multi-member assignment..."
    )
    kafka_topology = assert_kafka_partition_topology(
        parse_kafka_topic_partitions(fetch_kafka_topics_describe()),
        expected_diff_partitions=KAFKA_DIFF_PARTITIONS,
    )
    consumer_group = _wait_for_consumer_group_ready(
        expected_diff_partitions=KAFKA_DIFF_PARTITIONS,
        min_members=len(replicas),
    )
    print(
        f"  PASS: Kafka topology={kafka_topology}; "
        f"active_members={consumer_group['active_members']} "
        f"({consumer_group['partitions_per_member']})"
    )

    # Phase 1: Reset baseline via replica 1 and confirm all replicas are zeroed
    print("\n[1] Resetting baseline (DBs, Mock, Side-Effects, and Cluster via replica 1)...")
    _reset_cluster(replicas[0], replicas, reset_dbs=True)

    # Phase 2: Bulk Read (JSON + JSP HTML) + Write chain (POST -> PUT -> DELETE)
    total_reads = read_json_count + read_jsp_count
    total_writes = write_chains * 3
    print(
        f"\n[2] Sending {total_reads} Read requests ({read_json_count} JSON + {read_jsp_count} JSP HTML) "
        f"and {write_chains} Write chain(s) ({total_writes} ops) via APISIX {APISIX_BASE}..."
    )
    read_tasks: list[tuple[str, int]] = [
        ("json", 3000 + i) for i in range(read_json_count)
    ] + [
        ("jsp", 4000 + i) for i in range(read_jsp_count)
    ]

    read_req_ids: list[str] = []
    with ThreadPoolExecutor(max_workers=max(1, concurrency)) as pool:
        futures = [pool.submit(_send_read_request, kind, oid) for kind, oid in read_tasks]
        for fut in as_completed(futures):
            read_req_ids.append(fut.result())

    write_req_ids: list[str] = []
    for chain_idx in range(write_chains):
        write_req_ids.extend(_send_write_chain(chain_idx, replicas[0]))

    _wait_until_settled(replicas[0], expected_read=total_reads, expected_write=total_writes)

    # Phase 3: Cross-instance consistency + pairing rate + 0 duplicate verdicts + per-instance JSONL proof
    print(
        "\n[3] Verifying cross-instance /stats & /report consistency, pairing rate >= 99.5%, "
        "0 duplicates, and multi-instance verdict emission..."
    )
    views = _fetch_replica_views(replicas)
    assert_replica_views_consistent(views)

    results_limit = max(500, total_reads + total_writes + 50)
    _, _, results_payload = http_json(f"{replicas[0]}/results?limit={results_limit}")
    scaling_metrics = assert_scaling_verdicts(
        read_sent=total_reads,
        write_sent=total_writes,
        stats=views.stats[0],
        results=results_payload.get("results") or [],
    )

    run_request_ids = set(read_req_ids) | set(write_req_ids)
    per_instance_ids = read_instance_verdict_ids(
        REPORTS_DIR, DIFF_ENGINE_INSTANCE_IDS, run_request_ids
    )
    per_instance_verdicts = assert_multi_instance_verdict_distribution(
        per_instance_ids, run_request_ids, min_active_instances=len(replicas)
    )

    # Verify side-effect & direct shadow-write isolation
    _, _, cand_stats = http_json(f"{CANDIDATE_ADMIN}/_mock/stats")
    assert cand_stats["write_requests"] == 0, f"Unexpected direct shadow writes: {cand_stats}"
    _, _, se_stats = http_json(f"{SIDE_EFFECTS_ADMIN}/_side-effects/stats")
    assert se_stats["real_external_calls"] == 0, f"Unexpected real external calls: {se_stats}"

    print(
        f"  PASS: Read {scaling_metrics['read_paired']}/{total_reads} "
        f"({scaling_metrics['read_pairing_rate'] * 100:.2f}%), "
        f"Write {scaling_metrics['write_paired']}/{total_writes} "
        f"({scaling_metrics['write_pairing_rate'] * 100:.2f}%), "
        f"total_verdicts={scaling_metrics['total_verdicts']}, duplicates=0, "
        f"per_instance_verdicts={per_instance_verdicts}"
    )

    # Phase 4: Cross-instance reset consistency (reset via replica 2, verify all zeroed)
    print(f"\n[4] Verifying POST /reset on replica 2 ({replicas[1]}) zeroes all replicas...")
    _reset_cluster(replicas[1], replicas, reset_dbs=False)
    print("  PASS: All replicas returned zeroed /stats and empty /report after reset.")

    # Phase 5a: Candidate 5s slow response isolation (Primary stays HTTP 200 & fast)
    print("\n[5a] Verifying Candidate 5s slow response isolation (Primary HTTP 200 unaffected)...")
    try:
        status, _, resp = http_json(
            f"{CANDIDATE_ADMIN}/_mock/behavior",
            method="POST",
            body={"mode": "slow", "delay_ms": 5000},
        )
        assert status == 200 and resp.get("mode") == "slow", resp

        slow_uri = "/legacy/api/orders/9001"
        t0 = time.monotonic()
        p_status, p_headers, _ = http_json(f"{APISIX_BASE}{slow_uri}")
        p_elapsed = time.monotonic() - t0
        primary_probe = PrimaryProbe(status=p_status, elapsed_sec=p_elapsed)
        assert primary_probe.status == 200, (
            f"Primary must return HTTP 200 under Candidate 5s delay, got {primary_probe.status}"
        )
        assert primary_probe.elapsed_sec < primary_probe.max_latency_sec, (
            f"Primary blocked by Candidate 5s delay: elapsed={primary_probe.elapsed_sec:.3f}s"
        )
        assert p_headers.get("x-request-id"), "Missing X-Request-Id for slow isolation request"
        print(
            f"  PASS: Primary returned HTTP {primary_probe.status} in "
            f"{primary_probe.elapsed_sec:.3f}s despite 5s Candidate delay."
        )
    finally:
        http_json(f"{CANDIDATE_ADMIN}/_mock/behavior", method="POST", body={"mode": "match"})

    # Wait for the slow probe's in-flight primary log to drain into Diff Engine before resetting
    drain_deadline = time.time() + 7.0
    while time.time() < drain_deadline:
        _, _, st = http_json(f"{replicas[0]}/stats")
        if st.get("total_primary", 0) >= 1:
            break
        time.sleep(0.3)
    time.sleep(0.5)
    _reset_cluster(replicas[0], replicas, reset_dbs=False)

    # Phase 5b: Single-sided missing shadow -> strictly 1 SHADOW_MISSING_OR_TIMEOUT across cluster
    print("\n[5b] Verifying multi-replica atomic timeout claiming (single SHADOW_MISSING_OR_TIMEOUT)...")
    timeout_uri = "/legacy/api/orders/9002"
    timeout_req_id = f"mr-timeout-{uuid.uuid4().hex[:12]}"
    publish_unpaired_primary_event(req_id=timeout_req_id, uri=timeout_uri)

    _wait_for_timeout_verdict(replicas[0], timeout_sec=30.0)
    # Brief settle window to ensure no second replica emits a duplicate timeout
    time.sleep(1.5)

    timeout_views = _fetch_replica_views(replicas)
    timeout_results = [
        http_json(f"{base}/results?traffic_type=read&verdict=SHADOW_MISSING_OR_TIMEOUT&limit=20")[2]
        for base in replicas
    ]
    assert_timeout_isolation(
        req_id=timeout_req_id,
        expected_uri_fragment=timeout_uri,
        expected_traffic_type="read",
        primary_probe=primary_probe,
        views=timeout_views,
        replica_timeout_results=timeout_results,
    )
    print(
        f"  PASS: Cluster emitted exactly 1 SHADOW_MISSING_OR_TIMEOUT across all replicas "
        f"(req_id={timeout_req_id}, uri={timeout_uri}, traffic_type=read)"
    )

    # Clean final reset via replica 1
    _reset_cluster(replicas[0], replicas, reset_dbs=False)

    print("\nALL MULTI-REPLICA SCALING E2E CHECKS PASSED!")
    return {
        "kafka_topology": kafka_topology,
        "consumer_group": consumer_group,
        "per_instance_verdicts": per_instance_verdicts,
        "scaling": scaling_metrics,
        "timeout_isolation": {
            "request_id": timeout_req_id,
            "uri": timeout_uri,
            "primary_status": primary_probe.status,
            "primary_elapsed_sec": round(primary_probe.elapsed_sec, 4),
            "shadow_missing_count": 1,
        },
    }


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="End-to-end multi-replica Kafka + Redis + Diff Engine verification."
    )
    parser.add_argument("--read-json", type=int, default=160, help="Number of JSON read requests (default: 160)")
    parser.add_argument("--read-jsp", type=int, default=50, help="Number of JSP HTML read requests (default: 50)")
    parser.add_argument("--write-chains", type=int, default=1, help="Number of POST->PUT->DELETE chains (default: 1)")
    parser.add_argument("--concurrency", type=int, default=8, help="Concurrent read workers (default: 8)")
    return parser.parse_args(argv)


if __name__ == "__main__":
    try:
        args = _parse_args()
        run_multi_replica_verification(
            read_json_count=args.read_json,
            read_jsp_count=args.read_jsp,
            write_chains=args.write_chains,
            concurrency=args.concurrency,
        )
    except Exception as exc:
        print(f"\nFAILED: {exc}", file=sys.stderr)
        sys.exit(1)
