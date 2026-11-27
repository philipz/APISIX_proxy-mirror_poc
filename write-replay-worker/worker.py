"""Write Replay Worker: consumes recorded writes, replays to Candidate, queries both DBs, and publishes snapshots."""

import json
import logging
import os
from pathlib import Path
import signal
import sqlite3
import time
from typing import Any, Callable

from confluent_kafka import Consumer, KafkaError, Producer
import httpx

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger("write-replay-worker")

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
WRITE_REQUESTS_TOPIC = os.getenv("WRITE_REQUESTS_TOPIC", "shadow-diff-write-requests")
WRITE_PRIMARY_TOPIC = os.getenv("WRITE_PRIMARY_TOPIC", "shadow-diff-write-primary")
WRITE_CANDIDATE_TOPIC = os.getenv("WRITE_CANDIDATE_TOPIC", "shadow-diff-write-candidate")
CANDIDATE_BASE_URL = os.getenv("CANDIDATE_BASE_URL", "http://mock-springboot:8080")
SIDE_EFFECT_MOCK_URL = os.getenv("SIDE_EFFECT_MOCK_URL", "http://mock-side-effects:8080")
PRIMARY_DB_PATH = os.getenv("PRIMARY_DB_PATH", "/data/primary/orders.db")
SHADOW_DB_PATH = os.getenv("SHADOW_DB_PATH", "/data/shadow/orders.db")


def extract_order_id(uri: str) -> str | None:
    """Extract order_id from /legacy/api/orders/{order_id} or /api/v1/orders/{order_id}."""
    path = uri.split("?", 1)[0].rstrip("/")
    parts = [p for p in path.split("/") if p]
    if len(parts) >= 2 and parts[-2] == "orders":
        return parts[-1]
    return None


def is_collection_orders_post(method: str, uri: str) -> bool:
    """Return True when the request is a collection POST /legacy/api/orders or /api/v1/orders."""
    if method != "POST":
        return False
    path = uri.split("?", 1)[0].rstrip("/")
    return path in ("/legacy/api/orders", "/api/v1/orders")


def extract_response_order_id(body: str) -> str | None:
    """Extract order ID from a JSON response body string."""
    if not body:
        return None
    try:
        parsed = json.loads(body)
    except json.JSONDecodeError:
        return None
    if not isinstance(parsed, dict):
        return None
    for key in ("orderId", "order_id", "id"):
        val = parsed.get(key)
        if val is not None and str(val) != "":
            return str(val)
    return None


def _coerce_same_type(original: Any, candidate_id: str) -> Any:
    if isinstance(original, int) and not isinstance(original, bool):
        try:
            return int(candidate_id)
        except ValueError:
            return candidate_id
    return candidate_id


_ID_KEYS = ("orderId", "order_id", "id")


def _encode_body(raw_body: Any) -> bytes:
    """Encode request body to bytes without rewriting IDs."""
    if raw_body is None:
        return b""
    if isinstance(raw_body, str):
        return raw_body.encode("utf-8")
    if isinstance(raw_body, bytes):
        return raw_body
    return json.dumps(raw_body).encode("utf-8")


def _rewrite_value(value: Any, primary_id: str, candidate_id: str) -> Any:
    """Recursively rewrite matching order ID fields inside nested dicts and lists."""
    if isinstance(value, dict):
        rewritten: dict[str, Any] = {}
        for key, item in value.items():
            if (
                key in _ID_KEYS
                and item is not None
                and not isinstance(item, (dict, list))
                and str(item) == primary_id
            ):
                rewritten[key] = _coerce_same_type(item, candidate_id)
            else:
                rewritten[key] = _rewrite_value(item, primary_id, candidate_id)
        return rewritten
    if isinstance(value, list):
        return [_rewrite_value(item, primary_id, candidate_id) for item in value]
    return value


def rewrite_request_body_ids(raw_body: Any, primary_id: str, candidate_id: str | None) -> bytes:
    """Encode request body and recursively rewrite matching primary_id fields to candidate_id."""
    if raw_body is None:
        return b""
    if candidate_id is None:
        return _encode_body(raw_body)
    if isinstance(raw_body, str):
        if not raw_body:
            return b""
        try:
            parsed = json.loads(raw_body)
        except json.JSONDecodeError:
            return raw_body.encode("utf-8")
    elif isinstance(raw_body, (dict, list)):
        parsed = raw_body
    else:
        return _encode_body(raw_body)

    rewritten = _rewrite_value(parsed, primary_id, candidate_id)
    return json.dumps(rewritten).encode("utf-8")


def query_order_row(db_path: str, order_id: str) -> dict[str, Any] | None:
    """Read a single order row from SQLite without mutating the database."""
    path = Path(db_path)
    if not path.exists():
        return None
    try:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            cols = {r[1] for r in conn.execute("PRAGMA table_info(orders)").fetchall()}
            has_created_at = "created_at" in cols
            select_cols = (
                "order_id, customer_name, amount, tax, total, status, items_json, created_at, updated_at"
                if has_created_at
                else "order_id, customer_name, amount, tax, total, status, items_json, updated_at"
            )
            row = conn.execute(
                f"SELECT {select_cols} FROM orders WHERE order_id = ?",
                (order_id,),
            ).fetchone()
        finally:
            conn.close()
    except sqlite3.Error as exc:
        logger.warning("SQLite read failed for %s order_id=%s: %s", db_path, order_id, exc)
        return None

    if row is None:
        return None

    try:
        items = json.loads(row[6])
    except json.JSONDecodeError:
        items = row[6]

    result: dict[str, Any] = {
        "order_id": row[0],
        "customer_name": row[1],
        "amount": row[2],
        "tax": row[3],
        "total": row[4],
        "status": row[5],
        "items": items,
    }
    if has_created_at:
        result["created_at"] = row[7]
        result["updated_at"] = row[8]
    else:
        result["updated_at"] = row[7]
    return result


class WriteReplayWorker:
    """Sequential write replay worker bridging Kafka recording and Diff Engine."""

    def __init__(
        self,
        primary_db_path: str = PRIMARY_DB_PATH,
        shadow_db_path: str = SHADOW_DB_PATH,
        candidate_base_url: str = CANDIDATE_BASE_URL,
        write_primary_topic: str = WRITE_PRIMARY_TOPIC,
        write_candidate_topic: str = WRITE_CANDIDATE_TOPIC,
        publish_fn: Callable[[str, dict[str, Any]], None] | None = None,
        http_replay_fn: Callable[[str, str, dict[str, str], bytes], tuple[int, str]] | None = None,
        id_mapping_db_path: str | None = None,
        side_effect_mock_url: str = SIDE_EFFECT_MOCK_URL,
        side_effect_fetch_fn: Callable[[str], dict[str, Any]] | None = None,
    ) -> None:
        self.primary_db_path = primary_db_path
        self.shadow_db_path = shadow_db_path
        self.candidate_base_url = candidate_base_url.rstrip("/")
        self.write_primary_topic = write_primary_topic
        self.write_candidate_topic = write_candidate_topic
        self._publish_fn = publish_fn
        self._http_replay_fn = http_replay_fn
        self.side_effect_mock_url = side_effect_mock_url.rstrip("/")
        self._side_effect_fetch_fn = side_effect_fetch_fn
        self._http_client: httpx.Client | None = None
        self._id_map: dict[str, str] = {}
        self.id_mapping_db_path = (
            id_mapping_db_path
            or os.getenv("ID_MAPPING_DB_PATH")
            or str(Path(shadow_db_path).with_name("id_mapping.db"))
        )
        self._load_id_mappings()

    def _load_id_mappings(self) -> None:
        path = Path(self.id_mapping_db_path)
        if not path.exists():
            return
        try:
            with sqlite3.connect(str(path)) as conn:
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS id_mappings (primary_id TEXT PRIMARY KEY, candidate_id TEXT NOT NULL, updated_at REAL NOT NULL)"
                )
                for p_id, c_id in conn.execute("SELECT primary_id, candidate_id FROM id_mappings").fetchall():
                    self._id_map[str(p_id)] = str(c_id)
        except sqlite3.Error as exc:
            logger.warning("Failed loading id_mappings from %s: %s", self.id_mapping_db_path, exc)

    def _save_id_mapping(self, primary_id: str, candidate_id: str) -> None:
        self._id_map[primary_id] = candidate_id
        path = Path(self.id_mapping_db_path)
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            with sqlite3.connect(str(path)) as conn:
                conn.execute(
                    "CREATE TABLE IF NOT EXISTS id_mappings (primary_id TEXT PRIMARY KEY, candidate_id TEXT NOT NULL, updated_at REAL NOT NULL)"
                )
                conn.execute(
                    """
                    INSERT INTO id_mappings (primary_id, candidate_id, updated_at)
                    VALUES (?, ?, ?)
                    ON CONFLICT(primary_id) DO UPDATE SET
                        candidate_id = excluded.candidate_id,
                        updated_at = excluded.updated_at
                    """,
                    (primary_id, candidate_id, time.time()),
                )
                conn.commit()
        except sqlite3.Error as exc:
            logger.warning("Failed persisting id_mapping %s->%s: %s", primary_id, candidate_id, exc)

    def _replay_http(self, method: str, url: str, headers: dict[str, str], body: bytes) -> tuple[int, str]:
        if self._http_replay_fn is not None:
            return self._http_replay_fn(method, url, headers, body)
        if self._http_client is None:
            self._http_client = httpx.Client(timeout=10.0)
        resp = self._http_client.request(method, url, headers=headers, content=body)
        return resp.status_code, resp.text

    def _fetch_side_effects(self, req_id: str) -> dict[str, list[dict[str, Any]]]:
        empty: dict[str, list[dict[str, Any]]] = {"primary": [], "candidate": []}
        try:
            if self._side_effect_fetch_fn is not None:
                data = self._side_effect_fetch_fn(req_id)
            elif self.side_effect_mock_url:
                if self._http_client is None:
                    self._http_client = httpx.Client(timeout=2.0)
                resp = self._http_client.get(f"{self.side_effect_mock_url}/_side-effects/{req_id}", timeout=2.0)
                if resp.status_code != 200:
                    return empty
                data = resp.json()
            else:
                return empty
            if not isinstance(data, dict):
                return empty
            return {
                "primary": list(data.get("primary") or []),
                "candidate": list(data.get("candidate") or []),
            }
        except Exception as exc:
            logger.debug("Side-effect fetch skipped/failed req_id=%s: %s", req_id, exc)
            return empty

    def process_record(self, raw_value: bytes) -> bool:
        """Process one Kafka write record: replay to Candidate, query both DBs, publish snapshots."""
        try:
            record = json.loads(raw_value.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            logger.error("Invalid JSON in write request record: %s", exc)
            return False

        req = record.get("request", {})
        resp = record.get("response", {})
        headers = req.get("headers", {})
        req_id = headers.get("x-request-id") or headers.get("X-Request-Id")
        method = str(req.get("method", "")).upper()
        uri = str(req.get("uri", ""))

        if not req_id or method not in ("POST", "PUT", "DELETE"):
            logger.debug("Skipping record req_id=%s method=%s", req_id, method)
            return False

        is_collection_post = is_collection_orders_post(method, uri)
        raw_body = req.get("body")
        replay_headers = {
            "X-Request-Id": req_id,
            "X-Replay-Worker": "true",
            "Content-Type": headers.get("content-type", "application/json"),
        }

        mapped_candidate_id: str | None = None
        if is_collection_post:
            primary_id = extract_response_order_id(resp.get("body", ""))
            candidate_url = f"{self.candidate_base_url}/api/v1/orders"
            body_bytes = _encode_body(raw_body)
        else:
            primary_id = extract_order_id(uri)
            if not primary_id:
                logger.warning("Cannot extract order_id from uri=%s req_id=%s", uri, req_id)
                return False

            mapped_candidate_id = self._id_map.get(primary_id)
            target_order_id = mapped_candidate_id or primary_id
            candidate_url = f"{self.candidate_base_url}/api/v1/orders/{target_order_id}"
            body_bytes = rewrite_request_body_ids(raw_body, primary_id, mapped_candidate_id)

        try:
            cand_status, cand_body = self._replay_http(method, candidate_url, replay_headers, body_bytes)
        except Exception as exc:
            logger.error("Replay request failed req_id=%s url=%s: %s", req_id, candidate_url, exc)
            cand_status, cand_body = 502, json.dumps({"error": str(exc)})

        id_mapping: dict[str, str] | None = None
        if is_collection_post:
            candidate_id = extract_response_order_id(cand_body)
            if primary_id and candidate_id:
                self._save_id_mapping(primary_id, candidate_id)
                id_mapping = {"primary_id": primary_id, "candidate_id": candidate_id}
            shadow_target_id = candidate_id
        else:
            if mapped_candidate_id:
                id_mapping = {"primary_id": primary_id, "candidate_id": mapped_candidate_id}
            shadow_target_id = mapped_candidate_id or primary_id

        primary_db_row = query_order_row(self.primary_db_path, primary_id) if primary_id else None
        shadow_db_row = query_order_row(self.shadow_db_path, shadow_target_id) if shadow_target_id else None
        side_effects = self._fetch_side_effects(req_id)

        base_headers = {"x-request-id": req_id}
        primary_snapshot: dict[str, Any] = {
            "role": "primary",
            "event_type": "write_replay",
            "request": {"method": method, "uri": uri, "headers": base_headers},
            "response": {"status": resp.get("status"), "body": resp.get("body", "")},
            "db_row": primary_db_row,
            "side_effects": side_effects["primary"],
        }
        candidate_snapshot: dict[str, Any] = {
            "role": "candidate",
            "event_type": "write_replay",
            "request": {"method": method, "uri": uri, "headers": base_headers},
            "response": {"status": cand_status, "body": cand_body},
            "db_row": shadow_db_row,
            "side_effects": side_effects["candidate"],
        }
        if id_mapping is not None:
            primary_snapshot["id_mapping"] = id_mapping
            candidate_snapshot["id_mapping"] = id_mapping

        if self._publish_fn is not None:
            self._publish_fn(self.write_primary_topic, primary_snapshot)
            self._publish_fn(self.write_candidate_topic, candidate_snapshot)
        return True


def run_worker() -> None:
    """Run the sequential Kafka consumer loop."""
    stop = False

    def _handle_sig(_signum, _frame):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGINT, _handle_sig)
    signal.signal(signal.SIGTERM, _handle_sig)

    producer = Producer({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    consumer = Consumer(
        {
            "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
            "group.id": "write-replay-worker",
            "auto.offset.reset": "earliest",
            "allow.auto.create.topics": True,
        }
    )
    consumer.subscribe([WRITE_REQUESTS_TOPIC])
    logger.info("Write Replay Worker subscribed to %s", WRITE_REQUESTS_TOPIC)

    def _kafka_publish(topic: str, message: dict[str, Any]) -> None:
        producer.produce(topic, value=json.dumps(message, ensure_ascii=False).encode("utf-8"))
        producer.flush(timeout=5)

    worker = WriteReplayWorker(publish_fn=_kafka_publish)

    try:
        while not stop:
            msg = consumer.poll(0.25)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART:
                    time.sleep(0.5)
                    continue
                logger.error("Kafka consumer error: %s", msg.error())
                continue
            worker.process_record(msg.value())
    finally:
        consumer.close()
        producer.flush(timeout=5)


if __name__ == "__main__":
    run_worker()
