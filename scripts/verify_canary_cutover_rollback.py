#!/usr/bin/env python3
"""End-to-end verification script for Ticket 06: Stage 4 Canary Write Cutover & Instant Rollback."""

import argparse
import importlib.util
import json
import os
from pathlib import Path
import sys
import tempfile
import urllib.request

from fastapi.testclient import TestClient

REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from scripts.canary_traffic_split import (
    CANDIDATE_UPSTREAM_ID,
    DEFAULT_CANARY_WEIGHT,
    PRIMARY_UPSTREAM_ID,
    CanarySplitConfig,
    build_stage4_apisix_config,
    select_write_upstream,
    write_stage4_config,
)
from scripts.init_shadow_db import reset_both_dbs
from scripts.reverse_sync_guardrail import (
    ReverseSyncGuardrail,
    verify_reverse_sync_consistency,
)

DEFAULT_APISIX_URL = os.getenv("APISIX_URL", "http://127.0.0.1:9080")


def load_app_module(name: str, rel_path: str):
    """Dynamically load a repository Python module by relative path."""
    spec = importlib.util.spec_from_file_location(name, REPO_ROOT / rel_path)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _dispatch_write(
    apisix_cfg: dict,
    primary_client: TestClient,
    candidate_client: TestClient,
    method: str,
    path: str,
    headers: dict[str, str] | None = None,
    json_body: dict | None = None,
    bucket: int = 50,
):
    upstream = select_write_upstream(apisix_cfg, headers=headers, bucket=bucket)
    client = candidate_client if upstream == CANDIDATE_UPSTREAM_ID else primary_client
    resp = client.request(method, path, headers=headers or {}, json=json_body)
    return upstream, resp


def _http_json_request(
    base_url: str,
    method: str,
    path: str,
    headers: dict[str, str] | None = None,
    json_body: dict | None = None,
    timeout: float = 10.0,
) -> tuple[int, dict]:
    url = f"{base_url.rstrip('/')}{path}"
    req_headers = dict(headers or {})
    data = None
    if json_body is not None:
        data = json.dumps(json_body).encode("utf-8")
        req_headers.setdefault("Content-Type", "application/json")
    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        raw = resp.read().decode("utf-8")
        body = json.loads(raw) if raw else {}
        return resp.status, body


def run_live_verification(apisix_url: str = DEFAULT_APISIX_URL) -> dict:
    """Send live Stage 4 canary HTTP requests through APISIX (conf/apisix-stage4-canary.yaml)."""
    canary_headers = {"X-Canary-Write": "always"}

    print(f"[1] Sending live canary POST via {apisix_url}/legacy/api/orders (X-Canary-Write: always)...")
    post_status, post_body = _http_json_request(
        apisix_url,
        "POST",
        "/legacy/api/orders",
        headers=canary_headers,
        json_body={
            "customerName": "Live-Canary-User",
            "amount": 3000,
            "tax": 150,
            "total": 3150,
            "status": "CREATED",
        },
    )
    assert post_status == 200, f"Expected HTTP 200 from live canary POST, got {post_status}"
    candidate_order_id = str(post_body["orderId"])
    assert int(candidate_order_id) >= 50001, (
        f"Expected Candidate ID (>= 50001) with X-Canary-Write: always, got {candidate_order_id}"
    )

    print(f"[2] Sending live canary PUT /legacy/api/orders/{candidate_order_id}...")
    put_status, put_body = _http_json_request(
        apisix_url,
        "PUT",
        f"/legacy/api/orders/{candidate_order_id}",
        headers=canary_headers,
        json_body={
            "customerName": "Live-Canary-User",
            "amount": 3200,
            "tax": 160,
            "total": 3360,
            "status": "PAID",
        },
    )
    assert put_status == 200 and put_body.get("total") == 3360 and put_body.get("status") == "PAID"

    print(f"[3] Sending live canary DELETE /legacy/api/orders/{candidate_order_id}...")
    del_status, _ = _http_json_request(
        apisix_url,
        "DELETE",
        f"/legacy/api/orders/{candidate_order_id}",
        headers=canary_headers,
    )
    assert del_status == 200

    print(f"[4] Checking baseline GET {apisix_url}/legacy/api/orders/1001...")
    get_status, get_body = _http_json_request(apisix_url, "GET", "/legacy/api/orders/1001")
    assert get_status == 200

    summary = {
        "mode": "live",
        "apisix_url": apisix_url,
        "canary_order_id": candidate_order_id,
        "canary_post_status": post_status,
        "canary_put_status": put_status,
        "canary_delete_status": del_status,
        "baseline_get_status": get_status,
        "baseline_get_total": get_body.get("total"),
    }
    print("\nALL LIVE STAGE 4 CANARY APISIX CHECKS PASSED!")
    return summary


def run_offline_verification(work_dir: Path | None = None) -> dict:
    """Verify Stage 4 canary traffic-split, reverse sync guardrail, and instant rollback end-to-end."""
    temp_ctx = tempfile.TemporaryDirectory(prefix="ticket06-canary-") if work_dir is None else None
    base_dir = Path(temp_ctx.name) if temp_ctx is not None else Path(work_dir)

    prev_env = {
        k: os.environ.get(k)
        for k in ("PRIMARY_DB_PATH", "SHADOW_DB_PATH", "SIDE_EFFECT_ADAPTER")
    }

    try:
        primary_db = base_dir / "primary.db"
        shadow_db = base_dir / "shadow.db"
        canary_yaml_path = base_dir / "apisix-stage4-canary.yaml"

        print("[1] Initializing Primary DB and Candidate DB from identical baseline snapshot...")
        reset_both_dbs(str(primary_db), str(shadow_db))

        os.environ["PRIMARY_DB_PATH"] = str(primary_db)
        os.environ["SHADOW_DB_PATH"] = str(shadow_db)
        os.environ["SIDE_EFFECT_ADAPTER"] = "noop"

        primary_mod = load_app_module("verify_t06_primary_app", "mock-legacy-jsp/app.py")
        candidate_mod = load_app_module("verify_t06_candidate_app", "mock-springboot/app.py")
        primary_client = TestClient(primary_mod.app)
        candidate_client = TestClient(candidate_mod.app)

        print(
            f"[2] Enabling Stage 4 APISIX traffic-split canary "
            f"({DEFAULT_CANARY_WEIGHT}% Candidate + X-Canary-Write: always)..."
        )
        canary_split = CanarySplitConfig(
            candidate_weight=DEFAULT_CANARY_WEIGHT,
            enable_header_routing=True,
        )
        write_stage4_config(output_path=canary_yaml_path, split_config=canary_split)
        canary_cfg = build_stage4_apisix_config(split_config=canary_split)

        canary_header_upstream = select_write_upstream(
            canary_cfg, headers={"X-Canary-Write": "always"}, bucket=95
        )
        canary_weighted_candidate_upstream = select_write_upstream(
            canary_cfg, headers={}, bucket=2
        )
        canary_weighted_primary_upstream = select_write_upstream(
            canary_cfg, headers={}, bucket=50
        )
        assert canary_header_upstream == CANDIDATE_UPSTREAM_ID
        assert canary_weighted_candidate_upstream == CANDIDATE_UPSTREAM_ID
        assert canary_weighted_primary_upstream == PRIMARY_UPSTREAM_ID

        guardrail = ReverseSyncGuardrail(str(shadow_db), str(primary_db))

        print("[3] Executing mixed Primary + Candidate canary writes (POST/PUT/DELETE)...")
        # Non-canary write goes to Primary -> 10001
        up_p1, resp_p1 = _dispatch_write(
            canary_cfg,
            primary_client,
            candidate_client,
            "POST",
            "/legacy/api/orders",
            headers={},
            json_body={"customerName": "Primary-User-1", "amount": 1000, "tax": 50, "total": 1050, "status": "CREATED"},
            bucket=50,
        )
        assert up_p1 == PRIMARY_UPSTREAM_ID and resp_p1.status_code == 200
        assert str(resp_p1.json()["orderId"]) == "10001"

        # Canary header writes go to Candidate -> 50001 (keep & update) and 50002 (create & delete)
        canary_headers = {"X-Canary-Write": "always"}
        up_c1, resp_c1 = _dispatch_write(
            canary_cfg,
            primary_client,
            candidate_client,
            "POST",
            "/legacy/api/orders",
            headers=canary_headers,
            json_body={"customerName": "Canary-User-1", "amount": 3000, "tax": 150, "total": 3150, "status": "CREATED"},
            bucket=90,
        )
        assert up_c1 == CANDIDATE_UPSTREAM_ID and resp_c1.status_code == 200
        candidate_keep_id = str(resp_c1.json()["orderId"])

        up_c2, resp_c2 = _dispatch_write(
            canary_cfg,
            primary_client,
            candidate_client,
            "POST",
            "/legacy/api/orders",
            headers=canary_headers,
            json_body={"customerName": "Canary-User-2", "amount": 1200, "tax": 60, "total": 1260, "status": "CREATED"},
            bucket=90,
        )
        assert up_c2 == CANDIDATE_UPSTREAM_ID and resp_c2.status_code == 200
        candidate_del_id = str(resp_c2.json()["orderId"])

        print("[4] Running Reverse Sync Guardrail (Candidate DB -> Primary DB) during observation window...")
        sync_1 = guardrail.sync_once()
        assert sync_1["synced_upserts"] == 2
        assert sync_1["synced_deletes"] == 0
        assert sync_1["id_collisions"] == 0

        # Update candidate_keep_id and delete candidate_del_id on Candidate
        up_c1_put, resp_c1_put = _dispatch_write(
            canary_cfg,
            primary_client,
            candidate_client,
            "PUT",
            f"/legacy/api/orders/{candidate_keep_id}",
            headers=canary_headers,
            json_body={"customerName": "Canary-User-1", "amount": 3200, "tax": 160, "total": 3360, "status": "PAID"},
            bucket=90,
        )
        assert up_c1_put == CANDIDATE_UPSTREAM_ID and resp_c1_put.status_code == 200

        up_c2_del, resp_c2_del = _dispatch_write(
            canary_cfg,
            primary_client,
            candidate_client,
            "DELETE",
            f"/legacy/api/orders/{candidate_del_id}",
            headers=canary_headers,
            bucket=90,
        )
        assert up_c2_del == CANDIDATE_UPSTREAM_ID and resp_c2_del.status_code == 200

        sync_2 = guardrail.sync_once()
        assert sync_2["synced_upserts"] == 1
        assert sync_2["synced_deletes"] == 1
        assert sync_2["id_collisions"] == 0

        verify_reverse_sync_consistency(
            str(shadow_db),
            str(primary_db),
            expected_order_ids=[candidate_keep_id],
            deleted_order_ids=[candidate_del_id],
        )

        print("[5] Executing Instant Rollback (traffic-split -> 100% Primary, header routing disabled)...")
        rollback_split = CanarySplitConfig(candidate_weight=0, enable_header_routing=False)
        write_stage4_config(output_path=canary_yaml_path, split_config=rollback_split)
        rollback_cfg = build_stage4_apisix_config(split_config=rollback_split)
        rollback_upstream = select_write_upstream(
            rollback_cfg, headers={"X-Canary-Write": "always"}, bucket=0
        )
        assert rollback_upstream == PRIMARY_UPSTREAM_ID

        print("[6] Verifying post-rollback read/write continuity on Primary with zero data loss...")
        # Read Candidate-created order on Primary after rollback
        get_c1_primary = primary_client.get(f"/legacy/api/orders/{candidate_keep_id}")
        assert get_c1_primary.status_code == 200
        assert get_c1_primary.json()["total"] == 3360
        assert get_c1_primary.json()["status"] == "PAID"

        # Update Candidate-created order via rolled-back write route (hits Primary)
        up_rb_put, resp_rb_put = _dispatch_write(
            rollback_cfg,
            primary_client,
            candidate_client,
            "PUT",
            f"/legacy/api/orders/{candidate_keep_id}",
            headers=canary_headers,
            json_body={"customerName": "Canary-User-1", "amount": 3200, "tax": 160, "total": 3360, "status": "SHIPPED"},
            bucket=0,
        )
        assert up_rb_put == PRIMARY_UPSTREAM_ID and resp_rb_put.status_code == 200
        assert primary_client.get(f"/legacy/api/orders/{candidate_keep_id}").json()["status"] == "SHIPPED"

        # Create a brand new order on Primary after rollback -> 10002 (zero ID collision)
        up_rb_post, resp_rb_post = _dispatch_write(
            rollback_cfg,
            primary_client,
            candidate_client,
            "POST",
            "/legacy/api/orders",
            headers={},
            json_body={"customerName": "Post-Rollback-User", "amount": 2000, "tax": 100, "total": 2100, "status": "CREATED"},
            bucket=0,
        )
        assert up_rb_post == PRIMARY_UPSTREAM_ID and resp_rb_post.status_code == 200
        new_primary_id = str(resp_rb_post.json()["orderId"])
        assert new_primary_id == "10002"

        # Baseline read-diff order (1001) remains intact on both Primary and Candidate
        p_read_1001 = primary_client.get("/legacy/api/orders/1001").json()
        c_read_1001 = candidate_client.get("/api/v1/orders/1001").json()
        assert p_read_1001["total"] == 1050 and c_read_1001["total"] == 1050

        summary = {
            "mode": "offline",
            "canary_header_upstream": canary_header_upstream,
            "canary_weighted_candidate_upstream": canary_weighted_candidate_upstream,
            "canary_weighted_primary_upstream": canary_weighted_primary_upstream,
            "reverse_sync_upserts": sync_1["synced_upserts"] + sync_2["synced_upserts"],
            "reverse_sync_deletes": sync_1["synced_deletes"] + sync_2["synced_deletes"],
            "id_collisions": sync_1["id_collisions"] + sync_2["id_collisions"],
            "rollback_upstream_even_with_header": rollback_upstream,
            "post_rollback_read_candidate_order_total": get_c1_primary.json()["total"],
            "post_rollback_updated_candidate_order_status": "SHIPPED",
            "post_rollback_new_primary_order_id": new_primary_id,
            "baseline_read_diff_order_total": p_read_1001["total"],
        }
        print("\nALL STAGE 4 CANARY CUTOVER & INSTANT ROLLBACK CHECKS PASSED!")
        return summary
    finally:
        for key, value in prev_env.items():
            if value is None:
                os.environ.pop(key, None)
            else:
                os.environ[key] = value
        if temp_ctx is not None:
            temp_ctx.cleanup()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Verify Stage 4 canary write cutover (traffic-split), reverse sync guardrail, and instant rollback."
    )
    parser.add_argument(
        "--mode",
        choices=["offline", "live"],
        default="offline",
        help="Verification mode: 'offline' (local SQLite + TestClient) or 'live' (HTTP via APISIX).",
    )
    parser.add_argument(
        "--apisix-url",
        default=DEFAULT_APISIX_URL,
        help="APISIX gateway URL for --mode live.",
    )
    parser.add_argument(
        "--json",
        action="store_true",
        help="Print verification summary as JSON.",
    )
    args = parser.parse_args()
    summary = (
        run_live_verification(apisix_url=args.apisix_url)
        if args.mode == "live"
        else run_offline_verification()
    )
    if args.json:
        print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"\nFAILED: {exc}", file=sys.stderr)
        sys.exit(1)
