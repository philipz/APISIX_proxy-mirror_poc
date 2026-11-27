"""Offline config & verification-helper tests for Ticket 01: APISIX write recording."""

from pathlib import Path
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
APISIX_CONF_PATH = REPO_ROOT / "conf" / "apisix.yaml"


def _load_apisix_config() -> dict:
    raw = APISIX_CONF_PATH.read_text(encoding="utf-8")
    return yaml.safe_load(raw)


def _get_route(config: dict, route_id: str) -> dict:
    for route in config.get("routes", []):
        if route.get("id") == route_id:
            return route
    raise AssertionError(f"Route {route_id!r} not found in {APISIX_CONF_PATH}")


def test_order_write_primary_only_excludes_proxy_mirror_and_keeps_request_id() -> None:
    config = _load_apisix_config()
    route = _get_route(config, "order-write-primary-only")

    uris = route.get("uris") or ([route["uri"]] if "uri" in route else [])
    assert "/legacy/api/orders/*" in uris
    assert route["methods"] == ["POST", "PUT", "DELETE"]
    assert route["upstream_id"] == "legacy-jsp-upstream"

    plugins = route["plugins"]
    assert "proxy-mirror" not in plugins
    assert plugins["request-id"] == {
        "header_name": "X-Request-Id",
        "include_in_response": True,
        "algorithm": "uuid",
    }


def test_order_write_primary_only_sets_identity_encoding_and_kafka_logger() -> None:
    config = _load_apisix_config()
    route = _get_route(config, "order-write-primary-only")
    plugins = route["plugins"]

    assert plugins["proxy-rewrite"] == {
        "headers": {
            "set": {
                "Accept-Encoding": "identity",
            }
        }
    }

    assert plugins["kafka-logger"] == {
        "brokers": [{"host": "kafka", "port": 9092}],
        "kafka_topic": "shadow-diff-write-requests",
        "api_version": 2,
        "batch_max_size": 1,
        "include_req_body": True,
        "include_resp_body": True,
        "max_req_body_bytes": 524288,
        "max_resp_body_bytes": 524288,
        "log_format_extra": {"role": "primary"},
    }


def test_docker_compose_initializes_single_partition_write_topic_before_apisix() -> None:
    compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    services = compose["services"]

    assert "kafka-init" in services, "docker-compose.yml must define a kafka-init service"
    kafka_init = services["kafka-init"]
    assert kafka_init["depends_on"]["kafka"]["condition"] == "service_healthy"

    cmd_text = " ".join(kafka_init["command"]) if isinstance(kafka_init["command"], list) else str(kafka_init["command"])
    assert "--create" in cmd_text
    assert "--if-not-exists" in cmd_text
    assert "shadow-diff-write-requests" in cmd_text
    assert "--partitions 1" in cmd_text
    assert "--replication-factor 1" in cmd_text

    apisix_deps = services["apisix"]["depends_on"]
    assert apisix_deps["kafka-init"]["condition"] == "service_completed_successfully"


def test_verify_write_recording_parses_partition_count() -> None:
    from scripts.verify_write_recording import parse_topic_partition_count

    sample_describe = (
        "Topic: shadow-diff-write-requests\tTopicId: abc123\t"
        "PartitionCount: 1\tReplicationFactor: 1\tConfigs: \n"
        "\tTopic: shadow-diff-write-requests\tPartition: 0\tLeader: 1\tReplicas: 1\tIsr: 1\n"
    )
    assert parse_topic_partition_count(sample_describe) == 1


def test_verify_write_recording_validates_complete_record_and_fifo_order() -> None:
    from scripts.verify_write_recording import validate_write_record, verify_fifo_order

    rec1 = {
        "role": "primary",
        "request": {
            "method": "POST",
            "uri": "/legacy/api/orders/5001",
            "headers": {"x-request-id": "req-1", "content-type": "application/json"},
            "body": '{"seq": 1, "action": "create"}',
        },
        "response": {
            "status": 200,
            "body": '{"ok":true,"orderId":"5001","method":"POST"}',
        },
    }
    rec2 = {
        "role": "primary",
        "request": {
            "method": "PUT",
            "uri": "/legacy/api/orders/5001",
            "headers": {"X-Request-Id": "req-2", "content-type": "application/json"},
            "body": '{"seq": 2, "action": "update"}',
        },
        "response": {
            "status": 200,
            "body": '{"ok":true,"orderId":"5001","method":"PUT"}',
        },
    }

    validate_write_record(
        rec1,
        expected_req_id="req-1",
        expected_method="POST",
        expected_uri="/legacy/api/orders/5001",
        expected_body_fragment='"seq": 1',
    )
    verify_fifo_order([rec1, rec2], ["req-1", "req-2"])
