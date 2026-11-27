"""Tests for Ticket 06: Stage 4 Canary Write Cutover (traffic-split), Reverse Sync Guardrail, and Instant Rollback."""

from pathlib import Path
import importlib.util
import sqlite3
import sys
from fastapi.testclient import TestClient
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))
STAGE4_CONF_PATH = REPO_ROOT / "conf" / "apisix-stage4-canary.yaml"


def _load_module(name: str, rel_path: str):
    spec = importlib.util.spec_from_file_location(name, REPO_ROOT / rel_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def test_stage4_canary_config_file_is_valid_apisix_standalone_with_traffic_split() -> None:
    assert STAGE4_CONF_PATH.exists(), f"Missing {STAGE4_CONF_PATH}"
    raw = STAGE4_CONF_PATH.read_text(encoding="utf-8")
    assert raw.rstrip().endswith("#END"), "APISIX Standalone config must end with #END"

    config = yaml.safe_load(raw)
    routes_by_id = {r["id"]: r for r in config["routes"]}
    assert "order-write-primary-only" in routes_by_id
    write_route = routes_by_id["order-write-primary-only"]

    assert write_route["methods"] == ["POST", "PUT", "DELETE"]
    assert write_route["upstream_id"] == "legacy-jsp-upstream"

    plugins = write_route["plugins"]
    assert "proxy-mirror" not in plugins, "Write route must never enable proxy-mirror"
    assert "traffic-split" in plugins

    rules = plugins["traffic-split"]["rules"]
    assert len(rules) == 2

    # Rule 1: Canary test header routing -> 100% Candidate (springboot-upstream)
    header_rule = rules[0]
    assert header_rule["match"] == [{"vars": [["http_x_canary_write", "==", "always"]]}]
    assert header_rule["weighted_upstreams"] == [
        {"upstream_id": "springboot-upstream", "weight": 100}
    ]

    # Rule 2: Weighted percentage split between Candidate and Primary fallback
    weight_rule = rules[1]
    assert "match" not in weight_rule
    weighted = weight_rule["weighted_upstreams"]
    assert len(weighted) == 2
    assert weighted[0]["upstream_id"] == "springboot-upstream"
    assert 0 < weighted[0]["weight"] < 100
    assert "upstream_id" not in weighted[1]
    assert weighted[0]["weight"] + weighted[1]["weight"] == 100


def test_canary_config_builder_switches_weights_and_instant_rollback() -> None:
    from scripts.canary_traffic_split import (
        build_stage4_apisix_config,
        select_write_upstream,
    )

    # 25% Candidate canary + header routing
    canary_cfg = build_stage4_apisix_config(candidate_weight=25, enable_header_routing=True)
    write_route = next(r for r in canary_cfg["routes"] if r["id"] == "order-write-primary-only")
    assert "proxy-mirror" not in write_route["plugins"]
    ts_rules = write_route["plugins"]["traffic-split"]["rules"]
    assert len(ts_rules) == 2
    assert ts_rules[1]["weighted_upstreams"] == [
        {"upstream_id": "springboot-upstream", "weight": 25},
        {"weight": 75},
    ]

    # Header override routes to Candidate regardless of bucket
    assert select_write_upstream(canary_cfg, headers={"X-Canary-Write": "always"}, bucket=99) == "springboot-upstream"
    # Weighted split routes buckets 0..24 to Candidate and 25..99 to Primary
    assert select_write_upstream(canary_cfg, headers={}, bucket=10) == "springboot-upstream"
    assert select_write_upstream(canary_cfg, headers={}, bucket=25) == "legacy-jsp-upstream"

    # Instant rollback: 0% Candidate, header routing disabled -> 100% Primary
    rollback_cfg = build_stage4_apisix_config(candidate_weight=0, enable_header_routing=False)
    rb_route = next(r for r in rollback_cfg["routes"] if r["id"] == "order-write-primary-only")
    rb_rules = rb_route["plugins"]["traffic-split"]["rules"]
    assert len(rb_rules) == 1
    assert rb_rules[0]["weighted_upstreams"] == [
        {"upstream_id": "springboot-upstream", "weight": 0},
        {"weight": 100},
    ]
    assert select_write_upstream(rollback_cfg, headers={"X-Canary-Write": "always"}, bucket=0) == "legacy-jsp-upstream"
    assert select_write_upstream(rollback_cfg, headers={}, bucket=0) == "legacy-jsp-upstream"


def test_candidate_accepts_legacy_write_paths_for_stage4_traffic_split(tmp_path: Path, monkeypatch) -> None:
    shadow_db = tmp_path / "shadow.db"
    monkeypatch.setenv("SHADOW_DB_PATH", str(shadow_db))
    monkeypatch.setenv("SIDE_EFFECT_ADAPTER", "noop")

    sb_mod = _load_module("mock_springboot_t06_canary", "mock-springboot/app.py")
    client = TestClient(sb_mod.app)
    assert client.post("/_admin/db/reset", json={"orders": []}).status_code == 200

    # POST via legacy path (as routed directly by APISIX traffic-split)
    post_resp = client.post(
        "/legacy/api/orders",
        json={"customerName": "Canary-User", "amount": 3000, "tax": 150, "total": 3150, "status": "CREATED"},
    )
    assert post_resp.status_code == 200
    order_id = str(post_resp.json()["orderId"])
    assert int(order_id) >= 50001

    # PUT via legacy path
    put_resp = client.put(
        f"/legacy/api/orders/{order_id}",
        json={"customerName": "Canary-User", "amount": 3200, "tax": 160, "total": 3360, "status": "PAID"},
    )
    assert put_resp.status_code == 200
    assert put_resp.json()["total"] == 3360

    # DELETE via legacy path
    del_resp = client.delete(f"/legacy/api/orders/{order_id}")
    assert del_resp.status_code == 200
    with sqlite3.connect(shadow_db) as conn:
        assert conn.execute("SELECT order_id FROM orders WHERE order_id = ?", (order_id,)).fetchone() is None


def test_reverse_sync_guardrail_syncs_post_put_delete_without_id_collisions(tmp_path: Path, monkeypatch) -> None:
    from scripts.init_shadow_db import reset_both_dbs
    from scripts.reverse_sync_guardrail import ReverseSyncGuardrail

    primary_db = tmp_path / "primary.db"
    shadow_db = tmp_path / "shadow.db"
    reset_both_dbs(str(primary_db), str(shadow_db))

    monkeypatch.setenv("PRIMARY_DB_PATH", str(primary_db))
    monkeypatch.setenv("SHADOW_DB_PATH", str(shadow_db))
    monkeypatch.setenv("SIDE_EFFECT_ADAPTER", "noop")

    primary_mod = _load_module("mock_legacy_jsp_t06_sync", "mock-legacy-jsp/app.py")
    candidate_mod = _load_module("mock_springboot_t06_sync", "mock-springboot/app.py")
    p_client = TestClient(primary_mod.app)
    c_client = TestClient(candidate_mod.app)

    guardrail = ReverseSyncGuardrail(str(shadow_db), str(primary_db))

    # 1. Primary creates a normal order (ID 10001)
    p_post = p_client.post(
        "/legacy/api/orders",
        json={"customerName": "Primary-Only", "amount": 1000, "tax": 50, "total": 1050, "status": "CREATED"},
    )
    assert p_post.status_code == 200
    primary_order_id = str(p_post.json()["orderId"])
    assert primary_order_id == "10001"

    # 2. Candidate creates two canary orders (IDs 50001, 50002)
    c_post_1 = c_client.post(
        "/legacy/api/orders",
        json={"customerName": "Canary-Keep", "amount": 4000, "tax": 200, "total": 4200, "status": "CREATED"},
    )
    c_post_2 = c_client.post(
        "/legacy/api/orders",
        json={"customerName": "Canary-Delete", "amount": 1500, "tax": 75, "total": 1575, "status": "CREATED"},
    )
    cid_1 = str(c_post_1.json()["orderId"])
    cid_2 = str(c_post_2.json()["orderId"])
    assert cid_1 == "50001" and cid_2 == "50002"

    res1 = guardrail.sync_once()
    assert res1["synced_upserts"] == 2
    assert res1["synced_deletes"] == 0
    assert res1["id_collisions"] == 0

    # Idempotent when nothing changed
    res_noop = guardrail.sync_once()
    assert res_noop["synced_upserts"] == 0
    assert res_noop["synced_deletes"] == 0

    # 3. Candidate updates cid_1 and deletes cid_2
    assert c_client.put(
        f"/legacy/api/orders/{cid_1}",
        json={"customerName": "Canary-Keep", "amount": 4500, "tax": 225, "total": 4725, "status": "PAID"},
    ).status_code == 200
    assert c_client.delete(f"/legacy/api/orders/{cid_2}").status_code == 200

    res2 = guardrail.sync_once()
    assert res2["synced_upserts"] == 1
    assert res2["synced_deletes"] == 1
    assert res2["id_collisions"] == 0

    # Verify Primary DB has primary_order_id untouched, cid_1 updated, cid_2 deleted
    with sqlite3.connect(primary_db) as conn:
        p_row = conn.execute("SELECT customer_name, total, status FROM orders WHERE order_id = ?", (primary_order_id,)).fetchone()
        c1_row = conn.execute("SELECT customer_name, total, status FROM orders WHERE order_id = ?", (cid_1,)).fetchone()
        c2_row = conn.execute("SELECT customer_name FROM orders WHERE order_id = ?", (cid_2,)).fetchone()

    assert p_row == ("Primary-Only", 1050, "CREATED")
    assert c1_row == ("Canary-Keep", 4725, "PAID")
    assert c2_row is None


def test_instant_rollback_preserves_candidate_writes_and_continues_read_write_on_primary(tmp_path: Path) -> None:
    from scripts.verify_canary_cutover_rollback import run_offline_verification

    summary = run_offline_verification(work_dir=tmp_path)

    assert summary["canary_header_upstream"] == "springboot-upstream"
    assert summary["canary_weighted_candidate_upstream"] == "springboot-upstream"
    assert summary["canary_weighted_primary_upstream"] == "legacy-jsp-upstream"
    assert summary["reverse_sync_upserts"] >= 2
    assert summary["reverse_sync_deletes"] == 1
    assert summary["id_collisions"] == 0
    assert summary["rollback_upstream_even_with_header"] == "legacy-jsp-upstream"
    assert summary["post_rollback_read_candidate_order_total"] == 3360
    assert summary["post_rollback_updated_candidate_order_status"] == "SHIPPED"
    assert summary["post_rollback_new_primary_order_id"] == "10002"
    assert summary["baseline_read_diff_order_total"] == 1050


def test_arch_md_documents_stage4_canary_cutover_reverse_cdc_and_go_nogo_criteria() -> None:
    arch_text = (REPO_ROOT / "arch.md").read_text(encoding="utf-8")

    assert "## 5. Stage 4" in arch_text
    stage4_section = arch_text.split("## 5. Stage 4", 1)[1]

    # Required Stage 4 architecture & operational elements
    for required in (
        "traffic-split",
        "X-Canary-Write",
        "```mermaid",
        "Primary",
        "Candidate",
        "Diff Verdict",
        "BUSINESS_MISMATCH",
        "Go / No-Go",
        "conf/apisix-stage4-canary.yaml",
        "scripts/canary_traffic_split.py",
        "scripts/reverse_sync_guardrail.py",
    ):
        assert required in stage4_section, f"Missing {required!r} in arch.md Stage 4 section"

    # Glossary compliance: avoid forbidden terms in the new Stage 4 section
    for forbidden in ("舊系統", "主系統", "新系統", "影子系統", "鏡像子請求", "比對狀態"):
        assert forbidden not in stage4_section, f"Forbidden glossary term {forbidden!r} found in Stage 4 section"



