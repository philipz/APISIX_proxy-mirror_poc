"""Async Kafka dual-topic Diff Engine for Primary vs Candidate comparison."""

from contextlib import asynccontextmanager
import json
import logging
import os
from pathlib import Path
import re
import socket
import sys
import threading
import time
from typing import Any

from bs4 import BeautifulSoup
from confluent_kafka import Consumer, KafkaError
from deepdiff import DeepDiff
from fastapi import FastAPI

_MODULE_DIR = str(Path(__file__).resolve().parent)
if _MODULE_DIR not in sys.path:
    sys.path.insert(0, _MODULE_DIR)

from state_store import (  # noqa: E402
    DiffStateStore,
    MISMATCH_VERDICTS,
    TRAFFIC_TYPES,
    TRAFFIC_TYPE_READ,
    TRAFFIC_TYPE_WRITE,
    VERDICTS,
    VERDICT_BUSINESS_MISMATCH,
    VERDICT_EXACT_MATCH,
    VERDICT_NOISE_ONLY_DIFF,
    VERDICT_SHADOW_MISSING,
    create_state_store,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("diff-engine")

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
KAFKA_GROUP_ID = os.getenv("KAFKA_GROUP_ID", "apisix-shadow-diff-engine")
PRIMARY_TOPIC = os.getenv("PRIMARY_TOPIC", "shadow-diff-primary")
CANDIDATE_TOPIC = os.getenv("CANDIDATE_TOPIC", "shadow-diff-candidate")
WRITE_PRIMARY_TOPIC = os.getenv("WRITE_PRIMARY_TOPIC", "shadow-diff-write-primary")
WRITE_CANDIDATE_TOPIC = os.getenv("WRITE_CANDIDATE_TOPIC", "shadow-diff-write-candidate")
JOIN_TTL_SECONDS = float(os.getenv("JOIN_TTL_SECONDS", "15"))
TIMEOUT_SWEEP_INTERVAL_SECONDS = max(
    0.0, float(os.getenv("TIMEOUT_SWEEP_INTERVAL_SECONDS", "1.0"))
)
_DEFAULT_REPORT_PATH = "/app/reports/diff-results.jsonl"


def _sanitize_instance_id(raw: str) -> str:
    """Sanitize instance identifier so it is safe to embed in a filename."""
    cleaned = re.sub(r"[^A-Za-z0-9_.-]+", "_", raw.strip())
    return cleaned or "instance"


def _resolve_report_path() -> tuple[str, str]:
    """Resolve per-instance JSONL report path while preserving single-instance compatibility."""
    explicit_instance = (
        os.getenv("DIFF_ENGINE_INSTANCE_ID") or os.getenv("INSTANCE_ID") or ""
    ).strip()
    instance_id = _sanitize_instance_id(explicit_instance or socket.gethostname())
    raw_report_path = os.getenv("REPORT_PATH")
    base_path = raw_report_path if raw_report_path is not None else _DEFAULT_REPORT_PATH
    backend = os.getenv("STATE_STORE_BACKEND", "memory").strip().lower()

    # Separate JSONL files per instance whenever an explicit instance ID is provided,
    # when running in shared Redis mode, or when using the default report path.
    if explicit_instance or backend == "redis" or raw_report_path is None:
        stem, ext = os.path.splitext(base_path)
        return instance_id, f"{stem}-{instance_id}{ext}"

    return instance_id, base_path


INSTANCE_ID, REPORT_PATH = _resolve_report_path()

NOISE_FIELDS = {
    "serverTime",
    "traceId",
    "generatedAt",
    "updated_at",
    "created_at",
    "createdAt",
    "updatedAt",
    "captured_at",
}
MAPPED_ID_FIELDS = {"orderId", "order_id", "id"}

_report_lock = threading.Lock()
_stop_event = threading.Event()
state_store: DiffStateStore = create_state_store()


def _strip_noise(data: Any) -> Any:
    """Recursively remove known non-deterministic noise fields from dicts."""
    if isinstance(data, dict):
        return {k: _strip_noise(v) for k, v in data.items() if k not in NOISE_FIELDS}
    if isinstance(data, list):
        return [_strip_noise(item) for item in data]
    return data


def _canonicalize_mapped_ids(data: Any, primary_id: str, candidate_id: str) -> Any:
    """Replace mapped candidate_id with primary_id in known ID fields for comparison."""
    if isinstance(data, dict):
        out: dict[str, Any] = {}
        for k, v in data.items():
            if k in MAPPED_ID_FIELDS and v is not None and str(v) == candidate_id:
                if isinstance(v, int) and not isinstance(v, bool):
                    try:
                        out[k] = int(primary_id)
                    except ValueError:
                        out[k] = primary_id
                else:
                    out[k] = primary_id
            else:
                out[k] = _canonicalize_mapped_ids(v, primary_id, candidate_id)
        return out
    if isinstance(data, list):
        return [_canonicalize_mapped_ids(item, primary_id, candidate_id) for item in data]
    return data


def _normalize_html_order_detail(html_body: str) -> dict[str, Any]:
    """Extract semantic business fields from legacy JSP order detail HTML."""
    soup = BeautifulSoup(html_body, "html.parser")
    extracted: dict[str, Any] = {}
    for field in ("orderId", "amount", "status"):
        node = soup.select_one(f'[data-field="{field}"]')
        if node is not None:
            text = node.get_text(strip=True)
            if field == "amount":
                try:
                    extracted[field] = int(text)
                except ValueError:
                    extracted[field] = text
            else:
                extracted[field] = text
    return extracted


def _normalize_payload(uri: str, body: str, role: str) -> tuple[Any, str | None]:
    """Normalize HTTP response body into comparable Python structures."""
    if role == "primary" and "/legacy/order/detail.jsp" in uri:
        return _normalize_html_order_detail(body), None
    try:
        parsed = json.loads(body) if body else {}
        return _strip_noise(parsed), None
    except json.JSONDecodeError as exc:
        return {"_raw": body}, f"json_decode_error: {exc}"


def _is_numeric_format_only_diff(primary_norm: Any, candidate_norm: Any, diff: DeepDiff) -> bool:
    """Return True if all differences are purely numeric string vs number formatting."""
    if not isinstance(primary_norm, dict) or not isinstance(candidate_norm, dict):
        return False
    type_changes = diff.get("type_changes", {})
    if not type_changes or len(diff) > 1:
        return False
    for change in type_changes.values():
        old_val = change.get("old_value")
        new_val = change.get("new_value")
        try:
            if float(old_val) != float(new_val):
                return False
        except (TypeError, ValueError):
            return False
    return True


def _compare_pair(req_id: str, primary_msg: dict, candidate_msg: dict) -> dict[str, Any]:
    """Compare Primary and Candidate log records and produce a Diff Verdict."""
    p_req = primary_msg.get("request", {})
    p_resp = primary_msg.get("response", {})
    c_resp = candidate_msg.get("response", {})

    uri = p_req.get("uri", "")
    p_status = p_resp.get("status")
    c_status = c_resp.get("status")
    p_latency = primary_msg.get("latency", 0)
    c_latency = candidate_msg.get("latency", 0)
    is_write = primary_msg.get("event_type") == "write_replay" or candidate_msg.get("event_type") == "write_replay"
    traffic_type = TRAFFIC_TYPE_WRITE if is_write else TRAFFIC_TYPE_READ

    if p_status != c_status:
        return {
            "request_id": req_id,
            "uri": uri,
            "traffic_type": traffic_type,
            "verdict": VERDICT_BUSINESS_MISMATCH,
            "reason": f"status_mismatch: primary={p_status}, candidate={c_status}",
            "diff": {
                "values_changed": {
                    "root['http_status']": {
                        "old_value": p_status,
                        "new_value": c_status,
                    }
                }
            },
            "primary_status": p_status,
            "candidate_status": c_status,
            "latency_diff_ms": round(float(c_latency) - float(p_latency), 3),
            "timestamp": time.time(),
        }

    p_norm, p_err = _normalize_payload(uri, p_resp.get("body", ""), "primary")
    c_norm, c_err = _normalize_payload(uri, c_resp.get("body", ""), "candidate")

    if p_err or c_err:
        return {
            "request_id": req_id,
            "uri": uri,
            "traffic_type": traffic_type,
            "verdict": VERDICT_BUSINESS_MISMATCH,
            "reason": f"parse_error: primary={p_err}, candidate={c_err}",
            "primary_status": p_status,
            "candidate_status": c_status,
            "latency_diff_ms": round(float(c_latency) - float(p_latency), 3),
            "timestamp": time.time(),
        }

    if is_write:
        p_db = _strip_noise(primary_msg.get("db_row"))
        c_db = _strip_noise(candidate_msg.get("db_row"))
        p_side_effects = _strip_noise(primary_msg.get("side_effects", []))
        c_side_effects = _strip_noise(candidate_msg.get("side_effects", []))
        id_mapping = candidate_msg.get("id_mapping") or primary_msg.get("id_mapping")
        if isinstance(id_mapping, dict):
            mapped_p = id_mapping.get("primary_id")
            mapped_c = id_mapping.get("candidate_id")
            if mapped_p and mapped_c and str(mapped_p) != str(mapped_c):
                c_norm = _canonicalize_mapped_ids(c_norm, str(mapped_p), str(mapped_c))
                c_db = _canonicalize_mapped_ids(c_db, str(mapped_p), str(mapped_c))
                c_side_effects = _canonicalize_mapped_ids(c_side_effects, str(mapped_p), str(mapped_c))
        p_compare: Any = {"http": p_norm, "db": p_db, "side_effects": p_side_effects}
        c_compare: Any = {"http": c_norm, "db": c_db, "side_effects": c_side_effects}
    else:
        p_compare = p_norm
        c_compare = c_norm

    diff = DeepDiff(p_compare, c_compare, ignore_order=False)
    if not diff:
        verdict = VERDICT_EXACT_MATCH
        diff_detail: Any = None
    elif _is_numeric_format_only_diff(p_compare, c_compare, diff):
        verdict = VERDICT_NOISE_ONLY_DIFF
        diff_detail = json.loads(diff.to_json())
    else:
        verdict = VERDICT_BUSINESS_MISMATCH
        diff_detail = json.loads(diff.to_json())

    return {
        "request_id": req_id,
        "uri": uri,
        "traffic_type": traffic_type,
        "verdict": verdict,
        "diff": diff_detail,
        "primary_status": p_status,
        "candidate_status": c_status,
        "latency_diff_ms": round(float(c_latency) - float(p_latency), 3),
        "timestamp": time.time(),
    }


def _record_result(result: dict[str, Any]) -> None:
    """Persist result in the state store, JSONL report, and structured logs."""
    verdict = result["verdict"]
    state_store.record_result(result)

    report_dir = os.path.dirname(REPORT_PATH)
    with _report_lock:
        if report_dir:
            os.makedirs(report_dir, exist_ok=True)
        with open(REPORT_PATH, "a", encoding="utf-8") as fp:
            fp.write(json.dumps(result, ensure_ascii=False) + "\n")

    if verdict in MISMATCH_VERDICTS:
        logger.warning("VERDICT=%s req_id=%s detail=%s", verdict, result["request_id"], result)
    else:
        logger.info("VERDICT=%s req_id=%s uri=%s", verdict, result["request_id"], result.get("uri"))


def _flush_expired_pending() -> None:
    """Emit SHADOW_MISSING_OR_TIMEOUT for entries exceeding the join TTL."""
    now = time.time()
    expired = state_store.claim_expired(now=now, ttl_seconds=JOIN_TTL_SECONDS)

    for entry in expired:
        req_id = entry["request_id"]
        primary_msg = entry.get("primary") or {}
        candidate_msg = entry.get("candidate") or {}
        msg_for_meta = primary_msg if primary_msg else candidate_msg
        uri = msg_for_meta.get("request", {}).get("uri", "")
        traffic_type = entry.get("traffic_type")
        if traffic_type not in TRAFFIC_TYPES:
            is_write = (
                primary_msg.get("event_type") == "write_replay"
                or candidate_msg.get("event_type") == "write_replay"
            )
            traffic_type = TRAFFIC_TYPE_WRITE if is_write else TRAFFIC_TYPE_READ
        _record_result(
            {
                "request_id": req_id,
                "uri": uri,
                "traffic_type": traffic_type,
                "verdict": VERDICT_SHADOW_MISSING,
                "reason": (
                    "candidate_missing_within_ttl"
                    if entry.get("primary") is not None
                    else "primary_missing_within_ttl"
                ),
                "timestamp": now,
            }
        )


def _handle_kafka_message(topic: str, raw_value: bytes) -> None:
    """Process one Kafka log message and trigger comparison when paired."""
    try:
        payload = json.loads(raw_value.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        logger.error("Invalid JSON from topic %s: %s", topic, exc)
        return

    headers = payload.get("request", {}).get("headers", {})
    req_id = headers.get("x-request-id") or headers.get("X-Request-Id")
    if not req_id:
        logger.debug("Skipping message without x-request-id on topic %s", topic)
        return

    is_write_topic = topic in (WRITE_PRIMARY_TOPIC, WRITE_CANDIDATE_TOPIC) or payload.get("event_type") == "write_replay"
    traffic_type = TRAFFIC_TYPE_WRITE if is_write_topic else TRAFFIC_TYPE_READ
    role = payload.get("role")
    if role not in ("primary", "candidate"):
        role = "primary" if topic in (PRIMARY_TOPIC, WRITE_PRIMARY_TOPIC) else "candidate"

    pair = state_store.upsert_and_pair(
        req_id=req_id,
        role=role,
        traffic_type=traffic_type,
        payload=payload,
        now=time.time(),
        ttl_seconds=JOIN_TTL_SECONDS,
    )
    if pair is not None:
        result = _compare_pair(req_id, pair[0], pair[1])
        _record_result(result)


def _maybe_flush_expired_pending(
    last_sweep: float, now_monotonic: float | None = None
) -> float:
    """Throttle periodic timeout sweeps in the consumer loop by TIMEOUT_SWEEP_INTERVAL_SECONDS."""
    current = time.monotonic() if now_monotonic is None else now_monotonic
    if current - last_sweep >= TIMEOUT_SWEEP_INTERVAL_SECONDS:
        _flush_expired_pending()
        return current
    return last_sweep


def _consumer_loop() -> None:
    """Background loop consuming both Primary and Candidate Kafka topics."""
    conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": KAFKA_GROUP_ID,
        "auto.offset.reset": "earliest",
        "allow.auto.create.topics": True,
        "topic.metadata.refresh.interval.ms": 5000,
    }
    consumer = Consumer(conf)
    topics = [PRIMARY_TOPIC, CANDIDATE_TOPIC, WRITE_PRIMARY_TOPIC, WRITE_CANDIDATE_TOPIC]
    consumer.subscribe(topics)
    logger.info("Subscribed to topics: %s", ", ".join(topics))

    last_sweep = time.monotonic()
    try:
        while not _stop_event.is_set():
            msg = consumer.poll(0.25)
            last_sweep = _maybe_flush_expired_pending(last_sweep)
            if msg is None:
                continue
            err = msg.error()
            if err is not None:
                if err.code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    time.sleep(0.5)
                    continue
                logger.error("Kafka consumer error: %s", err)
                continue
            topic = msg.topic()
            raw_value = msg.value()
            if topic is not None and raw_value is not None:
                _handle_kafka_message(topic, raw_value)
    finally:
        consumer.close()


@asynccontextmanager
async def lifespan(_app: FastAPI):
    thread = threading.Thread(target=_consumer_loop, daemon=True)
    thread.start()
    yield
    _stop_event.set()
    thread.join(timeout=5)


app = FastAPI(title="APISIX Shadow Diff Engine", lifespan=lifespan)


@app.get("/stats")
async def get_stats() -> dict[str, Any]:
    """Return aggregated Diff Verdict statistics separated by READ and WRITE traffic."""
    return state_store.get_stats()


@app.get("/results")
async def get_results(
    limit: int = 50,
    traffic_type: str | None = None,
    verdict: str | None = None,
) -> dict[str, Any]:
    """Return latest comparison results with optional traffic_type and verdict filters."""
    items = state_store.get_results(limit=limit, traffic_type=traffic_type, verdict=verdict)
    return {"count": len(items), "results": items}


@app.get("/report")
async def get_report(limit: int = 100) -> dict[str, Any]:
    """Return structured READ/WRITE Diff Verdict summary and mismatch details."""
    return state_store.get_report(limit=limit)


@app.post("/reset")
async def reset_state() -> dict[str, str]:
    """Reset state store and truncate local JSONL report file."""
    state_store.reset()
    with _report_lock:
        if os.path.exists(REPORT_PATH):
            os.remove(REPORT_PATH)
    return {"status": "reset"}
