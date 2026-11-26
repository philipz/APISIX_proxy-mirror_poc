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
PRIMARY_DB_PATH = os.getenv("PRIMARY_DB_PATH", "/data/primary/orders.db")
SHADOW_DB_PATH = os.getenv("SHADOW_DB_PATH", "/data/shadow/orders.db")


def extract_order_id(uri: str) -> str | None:
    """Extract order_id from /legacy/api/orders/{order_id} or /api/v1/orders/{order_id}."""
    path = uri.split("?", 1)[0].rstrip("/")
    parts = [p for p in path.split("/") if p]
    if len(parts) >= 2 and parts[-2] == "orders":
        return parts[-1]
    return None


def query_order_row(db_path: str, order_id: str) -> dict[str, Any] | None:
    """Read a single order row from SQLite without mutating the database."""
    path = Path(db_path)
    if not path.exists():
        return None
    try:
        conn = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
        try:
            row = conn.execute(
                """
                SELECT order_id, customer_name, amount, tax, total, status, items_json, updated_at
                FROM orders
                WHERE order_id = ?
                """,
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

    return {
        "order_id": row[0],
        "customer_name": row[1],
        "amount": row[2],
        "tax": row[3],
        "total": row[4],
        "status": row[5],
        "items": items,
        "updated_at": row[7],
    }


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
    ) -> None:
        self.primary_db_path = primary_db_path
        self.shadow_db_path = shadow_db_path
        self.candidate_base_url = candidate_base_url.rstrip("/")
        self.write_primary_topic = write_primary_topic
        self.write_candidate_topic = write_candidate_topic
        self._publish_fn = publish_fn
        self._http_replay_fn = http_replay_fn
        self._http_client: httpx.Client | None = None

    def _replay_http(self, method: str, url: str, headers: dict[str, str], body: bytes) -> tuple[int, str]:
        if self._http_replay_fn is not None:
            return self._http_replay_fn(method, url, headers, body)
        if self._http_client is None:
            self._http_client = httpx.Client(timeout=10.0)
        resp = self._http_client.request(method, url, headers=headers, content=body)
        return resp.status_code, resp.text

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

        order_id = extract_order_id(uri)
        if not order_id:
            logger.warning("Cannot extract order_id from uri=%s req_id=%s", uri, req_id)
            return False

        candidate_url = f"{self.candidate_base_url}/api/v1/orders/{order_id}"
        raw_body = req.get("body")
        if raw_body is None:
            body_bytes = b""
        elif isinstance(raw_body, str):
            body_bytes = raw_body.encode("utf-8")
        else:
            body_bytes = json.dumps(raw_body).encode("utf-8")
        replay_headers = {
            "X-Request-Id": req_id,
            "X-Replay-Worker": "true",
            "Content-Type": headers.get("content-type", "application/json"),
        }

        try:
            cand_status, cand_body = self._replay_http(method, candidate_url, replay_headers, body_bytes)
        except Exception as exc:
            logger.error("Replay request failed req_id=%s url=%s: %s", req_id, candidate_url, exc)
            cand_status, cand_body = 502, json.dumps({"error": str(exc)})

        primary_db_row = query_order_row(self.primary_db_path, order_id)
        shadow_db_row = query_order_row(self.shadow_db_path, order_id)

        base_headers = {"x-request-id": req_id}
        primary_snapshot = {
            "role": "primary",
            "event_type": "write_replay",
            "request": {"method": method, "uri": uri, "headers": base_headers},
            "response": {"status": resp.get("status"), "body": resp.get("body", "")},
            "db_row": primary_db_row,
        }
        candidate_snapshot = {
            "role": "candidate",
            "event_type": "write_replay",
            "request": {"method": method, "uri": uri, "headers": base_headers},
            "response": {"status": cand_status, "body": cand_body},
            "db_row": shadow_db_row,
        }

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
