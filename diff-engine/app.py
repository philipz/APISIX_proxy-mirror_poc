"""Async Kafka dual-topic Diff Engine for Primary vs Candidate comparison."""

from contextlib import asynccontextmanager
import json
import logging
import os
import threading
import time
from typing import Any

from bs4 import BeautifulSoup
from confluent_kafka import Consumer, KafkaError
from deepdiff import DeepDiff
from fastapi import FastAPI

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("diff-engine")

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
PRIMARY_TOPIC = os.getenv("PRIMARY_TOPIC", "shadow-diff-primary")
CANDIDATE_TOPIC = os.getenv("CANDIDATE_TOPIC", "shadow-diff-candidate")
WRITE_PRIMARY_TOPIC = os.getenv("WRITE_PRIMARY_TOPIC", "shadow-diff-write-primary")
WRITE_CANDIDATE_TOPIC = os.getenv("WRITE_CANDIDATE_TOPIC", "shadow-diff-write-candidate")
JOIN_TTL_SECONDS = float(os.getenv("JOIN_TTL_SECONDS", "15"))
REPORT_PATH = os.getenv("REPORT_PATH", "/app/reports/diff-results.jsonl")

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

TRAFFIC_TYPE_READ = "read"
TRAFFIC_TYPE_WRITE = "write"
TRAFFIC_TYPES = (TRAFFIC_TYPE_READ, TRAFFIC_TYPE_WRITE)

VERDICT_EXACT_MATCH = "EXACT_MATCH"
VERDICT_NOISE_ONLY_DIFF = "NOISE_ONLY_DIFF"
VERDICT_BUSINESS_MISMATCH = "BUSINESS_MISMATCH"
VERDICT_SHADOW_MISSING = "SHADOW_MISSING_OR_TIMEOUT"
VERDICTS = (
    VERDICT_EXACT_MATCH,
    VERDICT_NOISE_ONLY_DIFF,
    VERDICT_BUSINESS_MISMATCH,
    VERDICT_SHADOW_MISSING,
)
MISMATCH_VERDICTS = (VERDICT_BUSINESS_MISMATCH, VERDICT_SHADOW_MISSING)

_lock = threading.Lock()
_stop_event = threading.Event()
_pending: dict[str, dict[str, Any]] = {}
_results: list[dict[str, Any]] = []


def _empty_verdict_counts() -> dict[str, int]:
    return {verdict: 0 for verdict in VERDICTS}


_stats: dict[str, Any] = {
    "total_primary": 0,
    "total_candidate": 0,
    "total_write_primary": 0,
    "total_write_candidate": 0,
    "verdicts": _empty_verdict_counts(),
    "verdicts_by_type": {traffic_type: _empty_verdict_counts() for traffic_type in TRAFFIC_TYPES},
}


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
    """Persist result in memory, JSONL report, and structured logs."""
    verdict = result["verdict"]
    traffic_type = result.get("traffic_type", TRAFFIC_TYPE_READ)
    if traffic_type not in TRAFFIC_TYPES:
        traffic_type = TRAFFIC_TYPE_READ
    report_dir = os.path.dirname(REPORT_PATH)
    with _lock:
        _stats["verdicts"][verdict] = _stats["verdicts"].get(verdict, 0) + 1
        type_verdicts = _stats["verdicts_by_type"].setdefault(traffic_type, _empty_verdict_counts())
        type_verdicts[verdict] = type_verdicts.get(verdict, 0) + 1
        _results.append(result)
        if len(_results) > 2000:
            del _results[: len(_results) - 2000]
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
    expired: list[tuple[str, dict[str, Any]]] = []
    with _lock:
        for req_id, entry in list(_pending.items()):
            if now - entry["first_seen"] >= JOIN_TTL_SECONDS:
                expired.append((req_id, _pending.pop(req_id)))

    for req_id, entry in expired:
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
                "reason": "candidate_missing_within_ttl" if "primary" in entry else "primary_missing_within_ttl",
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
    role = payload.get("role")
    if role not in ("primary", "candidate"):
        role = "primary" if topic in (PRIMARY_TOPIC, WRITE_PRIMARY_TOPIC) else "candidate"

    pair: tuple[dict, dict] | None = None
    with _lock:
        if is_write_topic:
            if role == "primary":
                _stats["total_write_primary"] += 1
            else:
                _stats["total_write_candidate"] += 1
        else:
            if role == "primary":
                _stats["total_primary"] += 1
            else:
                _stats["total_candidate"] += 1

        entry = _pending.setdefault(
            req_id,
            {
                "first_seen": time.time(),
                "traffic_type": TRAFFIC_TYPE_WRITE if is_write_topic else TRAFFIC_TYPE_READ,
            },
        )
        if is_write_topic:
            entry["traffic_type"] = TRAFFIC_TYPE_WRITE
        entry[role] = payload
        if "primary" in entry and "candidate" in entry:
            completed = _pending.pop(req_id)
            pair = (completed["primary"], completed["candidate"])

    if pair is not None:
        result = _compare_pair(req_id, pair[0], pair[1])
        _record_result(result)


def _consumer_loop() -> None:
    """Background loop consuming both Primary and Candidate Kafka topics."""
    conf = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "group.id": "apisix-shadow-diff-engine",
        "auto.offset.reset": "earliest",
        "allow.auto.create.topics": True,
        "topic.metadata.refresh.interval.ms": 5000,
    }
    consumer = Consumer(conf)
    topics = [PRIMARY_TOPIC, CANDIDATE_TOPIC, WRITE_PRIMARY_TOPIC, WRITE_CANDIDATE_TOPIC]
    consumer.subscribe(topics)
    logger.info("Subscribed to topics: %s", ", ".join(topics))

    try:
        while not _stop_event.is_set():
            msg = consumer.poll(0.25)
            _flush_expired_pending()
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    time.sleep(0.5)
                    continue
                logger.error("Kafka consumer error: %s", msg.error())
                continue
            _handle_kafka_message(msg.topic(), msg.value())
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


def _summarize_traffic_type_locked(
    traffic_type: str, primary_key: str, candidate_key: str
) -> dict[str, Any]:
    """Build summary metrics for a single traffic type while holding _lock."""
    verdicts = dict(_stats["verdicts_by_type"][traffic_type])
    pending_count = sum(
        1
        for entry in _pending.values()
        if entry.get("traffic_type", TRAFFIC_TYPE_READ) == traffic_type
    )
    return {
        "total_primary": _stats[primary_key],
        "total_candidate": _stats[candidate_key],
        "total_compared": sum(verdicts.values()),
        "pending_count": pending_count,
        "verdicts": verdicts,
    }


def _build_traffic_summary_locked() -> dict[str, dict[str, Any]]:
    """Build READ vs WRITE traffic summary while holding _lock."""
    return {
        TRAFFIC_TYPE_READ: _summarize_traffic_type_locked(
            TRAFFIC_TYPE_READ, "total_primary", "total_candidate"
        ),
        TRAFFIC_TYPE_WRITE: _summarize_traffic_type_locked(
            TRAFFIC_TYPE_WRITE, "total_write_primary", "total_write_candidate"
        ),
    }


@app.get("/stats")
async def get_stats() -> dict[str, Any]:
    """Return aggregated Diff Verdict statistics separated by READ and WRITE traffic."""
    with _lock:
        return {
            "total_primary": _stats["total_primary"],
            "total_candidate": _stats["total_candidate"],
            "total_write_primary": _stats["total_write_primary"],
            "total_write_candidate": _stats["total_write_candidate"],
            "pending_count": len(_pending),
            "verdicts": dict(_stats["verdicts"]),
            "by_traffic_type": _build_traffic_summary_locked(),
        }


@app.get("/results")
async def get_results(
    limit: int = 50,
    traffic_type: str | None = None,
    verdict: str | None = None,
) -> dict[str, Any]:
    """Return latest comparison results with optional traffic_type and verdict filters."""
    with _lock:
        items = list(_results)
    if traffic_type:
        items = [r for r in items if r.get("traffic_type") == traffic_type]
    if verdict:
        items = [r for r in items if r.get("verdict") == verdict]
    if limit > 0:
        items = items[-limit:]
    return {"count": len(items), "results": items}


@app.get("/report")
async def get_report(limit: int = 100) -> dict[str, Any]:
    """Return structured READ/WRITE Diff Verdict summary and mismatch details."""
    with _lock:
        summary = _build_traffic_summary_locked()
        mismatches = [
            r
            for r in _results
            if r.get("verdict") in MISMATCH_VERDICTS
        ]
    if limit > 0:
        mismatches = mismatches[-limit:]
    return {
        "summary": summary,
        "mismatch_count": len(mismatches),
        "mismatches": mismatches,
    }


@app.post("/reset")
async def reset_state() -> dict[str, str]:
    """Reset in-memory stats and truncate JSONL report file."""
    with _lock:
        _pending.clear()
        _results.clear()
        _stats["total_primary"] = 0
        _stats["total_candidate"] = 0
        _stats["total_write_primary"] = 0
        _stats["total_write_candidate"] = 0
        for k in _stats["verdicts"]:
            _stats["verdicts"][k] = 0
        for t in TRAFFIC_TYPES:
            for k in _stats["verdicts_by_type"][t]:
                _stats["verdicts_by_type"][t][k] = 0
        if os.path.exists(REPORT_PATH):
            os.remove(REPORT_PATH)
    return {"status": "reset"}
