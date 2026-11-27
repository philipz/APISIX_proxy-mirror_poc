"""Tests for Ticket 06: Stage 4 Canary Write Cutover (traffic-split), Reverse Sync Guardrail, and Instant Rollback."""

import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from fastapi.testclient import TestClient
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.verify_canary_cutover_rollback import load_app_module

STAGE4_CONF_PATH = REPO_ROOT / "conf" / "apisix-stage4-canary.yaml"
FORBIDDEN_GLOSSARY_TERMS = (
    "舊系統",
    "主系統",
    "新系統",
    "影子系統",
    "鏡像子請求",
    "副本請求",
    "Mirror Call",
    "比對狀態",
    "差異結果",
    "Check Result",
)


def test_stage4_canary_config_file_is_valid_apisix_standalone_with_traffic_split() -> None:
    assert STAGE4_CONF_PATH.exists(), f"Missing {STAGE4_CONF_PATH}"
    raw = STAGE4_CONF_PATH.read_text(encoding="utf-8")
    assert raw.rstrip().endswith("#END"), "APISIX Standalone config must end with #END"

    for forbidden in FORBIDDEN_GLOSSARY_TERMS:
        assert forbidden not in raw, f"Forbidden GLOSSARY.md term {forbidden!r} found in {STAGE4_CONF_PATH}"

    config = yaml.safe_load(raw)
    routes_by_id = {r["id"]: r for r in config["routes"]}
    assert "order-write-primary-only" in routes_by_id
    write_route = routes_by_id["order-write-primary-only"]

    assert write_route["methods"] == ["POST", "PUT", "DELETE"]
    assert write_route["upstream_id"] == "legacy-jsp-upstream"

    plugins = write_route["plugins"]
    assert "proxy-mirror" not in plugins, "Write route must never enable proxy-mirror"
    assert "kafka-logger" not in plugins, "Stage 4 write route must remove kafka-logger to avoid replay loops"
    assert "traffic-split" in plugins

    rules = plugins["traffic-split"]["rules"]
    assert len(rules) == 2

    # Rule 1: Canary test header routing -> 100% Candidate (springboot-upstream)
    header_rule = rules[0]
    assert header_rule["match"] == [{"vars": [["http_x_canary_write", "==", "always"]]}]
    assert header_rule["weighted_upstreams"] == [
        {"upstream_id": "springboot-upstream", "weight": 100}
    ]

    # Rule 2: Weighted percentage split defaults to 5% Candidate / 95% Primary fallback
    weight_rule = rules[1]
    assert "match" not in weight_rule
    weighted = weight_rule["weighted_upstreams"]
    assert weighted == [
        {"upstream_id": "springboot-upstream", "weight": 5},
        {"weight": 95},
    ]


def test_canary_config_builder_switches_weights_and_instant_rollback() -> None:
    from scripts.canary_traffic_split import (
        CanarySplitConfig,
        build_stage4_apisix_config,
        select_write_upstream,
    )

    # Default config: 5% Candidate / 95% Primary, no proxy-mirror, no kafka-logger
    default_cfg = build_stage4_apisix_config()
    default_write = next(r for r in default_cfg["routes"] if r["id"] == "order-write-primary-only")
    assert "proxy-mirror" not in default_write["plugins"]
    assert "kafka-logger" not in default_write["plugins"]
    assert default_write["plugins"]["traffic-split"]["rules"][1]["weighted_upstreams"] == [
        {"upstream_id": "springboot-upstream", "weight": 5},
        {"weight": 95},
    ]

    # 25% Candidate canary + header routing via CanarySplitConfig
    canary_cfg = build_stage4_apisix_config(
        CanarySplitConfig(candidate_weight=25, enable_header_routing=True)
    )
    write_route = next(r for r in canary_cfg["routes"] if r["id"] == "order-write-primary-only")
    assert "proxy-mirror" not in write_route["plugins"]
    assert "kafka-logger" not in write_route["plugins"]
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


def test_docker_compose_parameterizes_apisix_config_with_safe_default() -> None:
    compose = yaml.safe_load((REPO_ROOT / "docker-compose.yml").read_text(encoding="utf-8"))
    volumes = compose["services"]["apisix"]["volumes"]
    assert "${APISIX_CONFIG_FILE:-./conf/apisix.yaml}:/usr/local/apisix/conf/apisix.yaml:ro" in volumes


def test_candidate_accepts_legacy_write_paths_for_stage4_traffic_split(tmp_path: Path, monkeypatch) -> None:
    shadow_db = tmp_path / "shadow.db"
    monkeypatch.setenv("SHADOW_DB_PATH", str(shadow_db))
    monkeypatch.setenv("SIDE_EFFECT_ADAPTER", "noop")

    sb_mod = load_app_module("mock_springboot_t06_canary", "mock-springboot/app.py")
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

    primary_mod = load_app_module("mock_legacy_jsp_t06_sync", "mock-legacy-jsp/app.py")
    candidate_mod = load_app_module("mock_springboot_t06_sync", "mock-springboot/app.py")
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
    assert res1["skipped_ids"] == []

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


def test_reverse_sync_does_not_overwrite_primary_updates_to_untouched_baseline_order(
    tmp_path: Path, monkeypatch
) -> None:
    from scripts.init_shadow_db import reset_both_dbs
    from scripts.reverse_sync_guardrail import ReverseSyncGuardrail

    primary_db = tmp_path / "primary.db"
    shadow_db = tmp_path / "shadow.db"
    state_file = tmp_path / "sync_state.json"
    reset_both_dbs(str(primary_db), str(shadow_db))

    monkeypatch.setenv("PRIMARY_DB_PATH", str(primary_db))
    monkeypatch.setenv("SHADOW_DB_PATH", str(shadow_db))
    monkeypatch.setenv("SIDE_EFFECT_ADAPTER", "noop")

    primary_mod = load_app_module("mock_legacy_jsp_t06_baseline", "mock-legacy-jsp/app.py")
    p_client = TestClient(primary_mod.app)

    # Capture Candidate baseline snapshot
    guardrail = ReverseSyncGuardrail(str(shadow_db), str(primary_db), state_file=state_file)

    # Primary modifies baseline-1001 during canary window while Candidate never touches it
    put_resp = p_client.put(
        "/legacy/api/orders/baseline-1001",
        json={"customerName": "Primary-Updated-Baseline", "amount": 1800, "tax": 90, "total": 1890, "status": "SHIPPED"},
    )
    assert put_resp.status_code == 200

    # Sync both from existing instance and a fresh instance loading state_file
    res1 = guardrail.sync_once()
    assert res1["synced_upserts"] == 0
    assert res1["synced_deletes"] == 0
    assert res1["id_collisions"] == 0

    guardrail_reloaded = ReverseSyncGuardrail(str(shadow_db), str(primary_db), state_file=state_file)
    res2 = guardrail_reloaded.sync_once()
    assert res2["synced_upserts"] == 0
    assert res2["synced_deletes"] == 0

    with sqlite3.connect(primary_db) as conn:
        row = conn.execute(
            "SELECT customer_name, total, status FROM orders WHERE order_id = 'baseline-1001'"
        ).fetchone()
    assert row == ("Primary-Updated-Baseline", 1890, "SHIPPED")


def test_reverse_sync_skips_primary_row_on_id_collision_without_clobbering(tmp_path: Path) -> None:
    from scripts.init_shadow_db import reset_both_dbs
    from scripts.reverse_sync_guardrail import ReverseSyncGuardrail

    primary_db = tmp_path / "primary.db"
    shadow_db = tmp_path / "shadow.db"
    reset_both_dbs(str(primary_db), str(shadow_db))

    guardrail = ReverseSyncGuardrail(str(shadow_db), str(primary_db))

    # Primary owns order 99999
    with sqlite3.connect(primary_db) as conn:
        conn.execute(
            """
            INSERT INTO orders (order_id, customer_name, amount, tax, total, status, items_json, created_at, updated_at)
            VALUES ('99999', 'Primary-Owner', 5000, 250, 5250, 'PAID', '[]', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')
            """
        )
        conn.commit()

    # Candidate unexpectedly inserts a conflicting row with the same ID 99999
    with sqlite3.connect(shadow_db) as conn:
        conn.execute(
            """
            INSERT INTO orders (order_id, customer_name, amount, tax, total, status, items_json, created_at, updated_at)
            VALUES ('99999', 'Candidate-Collider', 100, 5, 105, 'CREATED', '[]', '2026-01-01T00:01:00Z', '2026-01-01T00:01:00Z')
            """
        )
        conn.commit()

    res = guardrail.sync_once()
    assert res["id_collisions"] == 1
    assert res["skipped_ids"] == ["99999"]
    assert res["synced_upserts"] == 0
    assert res["upserted_ids"] == []

    # Primary's row MUST remain intact and un-clobbered
    with sqlite3.connect(primary_db) as conn:
        p_row = conn.execute(
            "SELECT customer_name, total, status FROM orders WHERE order_id = '99999'"
        ).fetchone()
    assert p_row == ("Primary-Owner", 5250, "PAID")

    # Even if Candidate later deletes its colliding row, Primary's row must NOT be deleted
    with sqlite3.connect(shadow_db) as conn:
        conn.execute("DELETE FROM orders WHERE order_id = '99999'")
        conn.commit()
    res_after_del = guardrail.sync_once()
    assert res_after_del["synced_deletes"] == 0
    with sqlite3.connect(primary_db) as conn:
        p_row_after = conn.execute(
            "SELECT customer_name, total, status FROM orders WHERE order_id = '99999'"
        ).fetchone()
    assert p_row_after == ("Primary-Owner", 5250, "PAID")


def test_reverse_sync_cli_watch_mode_persists_state_and_propagates_delete_across_invocations(
    tmp_path: Path,
) -> None:
    from scripts.init_shadow_db import reset_both_dbs

    primary_db = tmp_path / "primary.db"
    shadow_db = tmp_path / "shadow.db"
    state_file = tmp_path / "reverse_sync_state.json"
    reset_both_dbs(str(primary_db), str(shadow_db))

    script_path = REPO_ROOT / "scripts" / "reverse_sync_guardrail.py"

    # Run 1: initialize baseline state file in watch mode (2 cycles)
    proc1 = subprocess.run(
        [
            sys.executable,
            str(script_path),
            "--candidate-db",
            str(shadow_db),
            "--primary-db",
            str(primary_db),
            "--state-file",
            str(state_file),
            "--watch",
            "--interval",
            "0.01",
            "--max-cycles",
            "2",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    lines1 = [json.loads(line) for line in proc1.stdout.strip().splitlines()]
    assert len(lines1) == 2
    assert lines1[0]["cycle"] == 1 and lines1[1]["cycle"] == 2
    assert state_file.exists()

    # Candidate inserts order 50001
    with sqlite3.connect(shadow_db) as conn:
        conn.execute(
            """
            INSERT INTO orders (order_id, customer_name, amount, tax, total, status, items_json, created_at, updated_at)
            VALUES ('50001', 'Watch-User', 2500, 125, 2625, 'CREATED', '[]', '2026-01-01T00:00:00Z', '2026-01-01T00:00:00Z')
            """
        )
        conn.commit()

    # Run 2: watch mode picks up 50001, syncs to Primary, persists state
    proc2 = subprocess.run(
        [
            sys.executable,
            str(script_path),
            "--candidate-db",
            str(shadow_db),
            "--primary-db",
            str(primary_db),
            "--state-file",
            str(state_file),
            "--watch",
            "--interval",
            "0.01",
            "--max-cycles",
            "2",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    lines2 = [json.loads(line) for line in proc2.stdout.strip().splitlines()]
    assert len(lines2) == 2
    assert lines2[0]["synced_upserts"] == 1
    assert lines2[0]["upserted_ids"] == ["50001"]
    assert lines2[1]["synced_upserts"] == 0

    with sqlite3.connect(primary_db) as conn:
        assert conn.execute("SELECT customer_name FROM orders WHERE order_id = '50001'").fetchone() == ("Watch-User",)

    # Candidate deletes order 50001
    with sqlite3.connect(shadow_db) as conn:
        conn.execute("DELETE FROM orders WHERE order_id = '50001'")
        conn.commit()

    # Run 3: fresh CLI invocation loads persisted state_file and propagates DELETE to Primary
    proc3 = subprocess.run(
        [
            sys.executable,
            str(script_path),
            "--candidate-db",
            str(shadow_db),
            "--primary-db",
            str(primary_db),
            "--state-file",
            str(state_file),
            "--watch",
            "--interval",
            "0.01",
            "--max-cycles",
            "2",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    lines3 = [json.loads(line) for line in proc3.stdout.strip().splitlines()]
    assert len(lines3) == 2
    assert lines3[0]["synced_deletes"] == 1
    assert lines3[0]["deleted_ids"] == ["50001"]
    assert lines3[1]["synced_deletes"] == 0

    with sqlite3.connect(primary_db) as conn:
        assert conn.execute("SELECT order_id FROM orders WHERE order_id = '50001'").fetchone() is None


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
        "write-replay-worker",
        "kafka-logger",
    ):
        assert required in stage4_section, f"Missing {required!r} in arch.md Stage 4 section"

    # Glossary compliance: avoid forbidden terms in the new Stage 4 section
    for forbidden in FORBIDDEN_GLOSSARY_TERMS:
        assert forbidden not in stage4_section, f"Forbidden glossary term {forbidden!r} found in Stage 4 section"
