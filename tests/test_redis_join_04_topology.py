"""Offline topology & contract tests for Redis Join Ticket 04.

Verifies the multi-partition Kafka, Redis, and multi-replica Diff Engine
container orchestration topology against all Ticket 04 acceptance criteria
and ADRs 0001 / 0002.
"""

from __future__ import annotations

import importlib
import os
from pathlib import Path
import re
import subprocess
import sys

import pytest
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
COMPOSE_PATH = REPO_ROOT / "docker-compose.yml"
APISIX_CONF_PATH = REPO_ROOT / "conf" / "apisix.yaml"
DIFF_ENGINE_DIR = REPO_ROOT / "diff-engine"

DIFF_TOPICS = (
    "shadow-diff-primary",
    "shadow-diff-candidate",
    "shadow-diff-write-primary",
    "shadow-diff-write-candidate",
)
WRITE_REQUESTS_TOPIC = "shadow-diff-write-requests"


def _load_compose() -> dict:
    return yaml.safe_load(COMPOSE_PATH.read_text(encoding="utf-8"))


def _render_compose_config(extra_env: dict[str, str] | None = None) -> dict:
    env = os.environ.copy()
    env.pop("DIFF_TOPIC_PARTITIONS", None)
    if extra_env:
        env.update(extra_env)
    proc = subprocess.run(
        ["docker", "compose", "-f", str(COMPOSE_PATH), "config"],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    return yaml.safe_load(proc.stdout)


def _normalize_env(raw_env: dict | list | None) -> dict[str, str]:
    if not raw_env:
        return {}
    if isinstance(raw_env, dict):
        return {str(k): str(v) for k, v in raw_env.items()}
    result: dict[str, str] = {}
    for entry in raw_env:
        if "=" in entry:
            k, v = entry.split("=", 1)
            result[k] = v
    return result


def _diff_engine_services(services: dict) -> dict[str, dict]:
    return {
        name: cfg
        for name, cfg in services.items()
        if name == "diff-engine" or name.startswith("diff-engine-")
    }


def _extract_host_ports(service_cfg: dict) -> list[int]:
    ports: list[int] = []
    for item in service_cfg.get("ports", []):
        if isinstance(item, str):
            # Format: "18083:8080" or "127.0.0.1:18083:8080"
            parts = item.split(":")
            ports.append(int(parts[-2]))
        elif isinstance(item, dict) and "published" in item:
            ports.append(int(item["published"]))
    return ports


def test_redis_service_defined_with_healthcheck_and_diff_engine_dependencies() -> None:
    compose = _load_compose()
    services = compose["services"]

    assert "redis" in services, "docker-compose.yml must define a single-node redis service"
    redis_svc = services["redis"]
    assert redis_svc["image"] == "redis:7-alpine"

    hc = redis_svc.get("healthcheck")
    assert hc is not None, "redis service must define a healthcheck"
    hc_text = " ".join(hc["test"]) if isinstance(hc["test"], list) else str(hc["test"])
    assert "redis-cli" in hc_text and "ping" in hc_text

    diff_services = _diff_engine_services(services)
    assert len(diff_services) >= 2, "at least 2 diff-engine services must be configured"
    for name, svc in diff_services.items():
        deps = svc.get("depends_on", {})
        assert deps.get("redis", {}).get("condition") == "service_healthy", (
            f"{name} must wait for redis service_healthy"
        )
        assert deps.get("kafka", {}).get("condition") == "service_healthy", (
            f"{name} must wait for kafka service_healthy"
        )
        assert deps.get("kafka-init", {}).get("condition") == "service_completed_successfully", (
            f"{name} must wait for kafka-init service_completed_successfully"
        )


def test_kafka_init_creates_four_diff_topics_with_configurable_partitions_and_single_partition_write_requests() -> None:
    default_cfg = _render_compose_config()
    kafka_init_default = default_cfg["services"]["kafka-init"]
    env_default = _normalize_env(kafka_init_default.get("environment"))
    assert env_default.get("DIFF_TOPIC_PARTITIONS") == "4"

    override_cfg = _render_compose_config({"DIFF_TOPIC_PARTITIONS": "8"})
    kafka_init_override = override_cfg["services"]["kafka-init"]
    env_override = _normalize_env(kafka_init_override.get("environment"))
    assert env_override.get("DIFF_TOPIC_PARTITIONS") == "8"

    cmd = kafka_init_default["command"]
    cmd_text = " ".join(cmd) if isinstance(cmd, list) else str(cmd)

    # All 4 diff topics must be created using the configurable partition variable (not hardcoded 1).
    for topic in DIFF_TOPICS:
        assert re.search(
            rf"--topic\s+{re.escape(topic)}\s+--partitions\s+(?:\"|\')?\$+\{{?(?:DIFF_TOPIC_PARTITIONS(?::-4)?|PARTITIONS)\}}?(?:\"|\')?",
            cmd_text,
        ), f"Topic {topic} must use configurable DIFF_TOPIC_PARTITIONS in kafka-init"

    # Write recording topic must remain strictly 1 partition for global FIFO ordering.
    assert re.search(
        rf"--topic\s+{re.escape(WRITE_REQUESTS_TOPIC)}\s+--partitions\s+1\b",
        cmd_text,
    ), f"{WRITE_REQUESTS_TOPIC} must strictly remain 1 partition"


def test_adr_0001_kafka_version_and_adr_0002_loopback_shadow_preserved() -> None:
    compose = _load_compose()
    services = compose["services"]

    # ADR-0001: Pin Kafka to 3.9.2
    assert services["kafka"]["image"] == "apache/kafka:3.9.2"
    assert services["kafka-init"]["image"] == "apache/kafka:3.9.2"

    # write-replay-worker remains single replica
    replay_services = [
        name for name in services if name == "write-replay-worker" or name.startswith("write-replay-worker-")
    ]
    assert replay_services == ["write-replay-worker"]
    replay_svc = services["write-replay-worker"]
    replicas = replay_svc.get("deploy", {}).get("replicas", 1)
    assert replicas == 1

    # ADR-0002: Loopback /_shadow/* routes with 127.0.0.1 ip-restriction and kafka-logger api_version: 2
    apisix_cfg = yaml.safe_load(APISIX_CONF_PATH.read_text(encoding="utf-8"))
    shadow_routes = [
        r for r in apisix_cfg.get("routes", []) if str(r.get("uri", "")).startswith("/_shadow/")
    ]
    assert len(shadow_routes) >= 2
    for route in shadow_routes:
        plugins = route["plugins"]
        assert plugins["ip-restriction"]["whitelist"] == ["127.0.0.1"]
        assert plugins["kafka-logger"]["api_version"] == 2


def test_multiple_diff_engine_replicas_share_group_and_redis_with_distinct_identities_and_ports() -> None:
    compose = _load_compose()
    services = compose["services"]
    diff_services = _diff_engine_services(services)

    assert "diff-engine" in diff_services, "primary diff-engine service name must be preserved"
    assert len(diff_services) >= 2, "at least 2 diff-engine instances must be defined"

    group_ids: set[str] = set()
    redis_urls: set[str] = set()
    instance_ids: list[str] = []
    container_names: list[str] = []
    exposed_ports: list[int] = []

    for name, svc in diff_services.items():
        env = _normalize_env(svc.get("environment"))
        assert env.get("STATE_STORE_BACKEND") == "redis", f"{name} must use redis state store"
        assert env.get("REDIS_URL"), f"{name} must configure REDIS_URL"
        assert env.get("KAFKA_GROUP_ID") == "apisix-shadow-diff-engine", (
            f"{name} must share Kafka consumer group 'apisix-shadow-diff-engine'"
        )
        assert env.get("DIFF_ENGINE_INSTANCE_ID"), f"{name} must configure a distinct DIFF_ENGINE_INSTANCE_ID"
        assert svc.get("healthcheck") is not None, f"{name} must define a healthcheck"

        group_ids.add(env["KAFKA_GROUP_ID"])
        redis_urls.add(env["REDIS_URL"])
        instance_ids.append(env["DIFF_ENGINE_INSTANCE_ID"])
        if "container_name" in svc:
            container_names.append(svc["container_name"])

        ports = _extract_host_ports(svc)
        assert len(ports) >= 1, f"{name} must expose an externally accessible HTTP port"
        exposed_ports.extend(ports)

    assert len(group_ids) == 1
    assert len(redis_urls) == 1
    assert len(set(instance_ids)) == len(instance_ids), "each replica needs a unique DIFF_ENGINE_INSTANCE_ID"
    assert len(set(container_names)) == len(container_names), "each replica needs a unique container_name"
    assert len(set(exposed_ports)) == len(exposed_ports), "each replica needs a distinct host port"
    assert 18083 in exposed_ports, "port 18083 must be preserved for backward compatibility"


def test_diff_engine_reads_kafka_group_id_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    if str(DIFF_ENGINE_DIR) not in sys.path:
        sys.path.insert(0, str(DIFF_ENGINE_DIR))

    monkeypatch.setenv("STATE_STORE_BACKEND", "memory")
    monkeypatch.setenv("KAFKA_GROUP_ID", "custom-diff-group")
    if "app" in sys.modules:
        del sys.modules["app"]
    app_module = importlib.import_module("app")
    try:
        assert app_module.KAFKA_GROUP_ID == "custom-diff-group"
    finally:
        monkeypatch.delenv("KAFKA_GROUP_ID", raising=False)
        del sys.modules["app"]
