"""Unit tests for Ticket 05: Multi-Replica Read/Write Scaling Verification script."""

from __future__ import annotations

import importlib.util
from pathlib import Path
import sys

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent


def _load_script_module(name: str = "verify_multi_replica_scaling_t05"):
    spec = importlib.util.spec_from_file_location(
        name, REPO_ROOT / "scripts" / "verify_multi_replica_scaling.py"
    )
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    sys.modules[name] = mod
    spec.loader.exec_module(mod)
    return mod


def _make_stats(
    read_exact: int = 0,
    read_noise: int = 0,
    read_mismatch: int = 0,
    read_timeout: int = 0,
    write_exact: int = 0,
    write_noise: int = 0,
    write_mismatch: int = 0,
    write_timeout: int = 0,
    pending_read: int = 0,
    pending_write: int = 0,
) -> dict:
    read_compared = read_exact + read_noise + read_mismatch + read_timeout
    write_compared = write_exact + write_noise + write_mismatch + write_timeout
    return {
        "total_primary": read_compared + pending_read,
        "total_candidate": read_compared - read_timeout,
        "total_write_primary": write_compared + pending_write,
        "total_write_candidate": write_compared - write_timeout,
        "pending_count": pending_read + pending_write,
        "verdicts": {
            "EXACT_MATCH": read_exact + write_exact,
            "NOISE_ONLY_DIFF": read_noise + write_noise,
            "BUSINESS_MISMATCH": read_mismatch + write_mismatch,
            "SHADOW_MISSING_OR_TIMEOUT": read_timeout + write_timeout,
        },
        "by_traffic_type": {
            "read": {
                "total_primary": read_compared + pending_read,
                "total_candidate": read_compared - read_timeout,
                "total_compared": read_compared,
                "pending_count": pending_read,
                "verdicts": {
                    "EXACT_MATCH": read_exact,
                    "NOISE_ONLY_DIFF": read_noise,
                    "BUSINESS_MISMATCH": read_mismatch,
                    "SHADOW_MISSING_OR_TIMEOUT": read_timeout,
                },
            },
            "write": {
                "total_primary": write_compared + pending_write,
                "total_candidate": write_compared - write_timeout,
                "total_compared": write_compared,
                "pending_count": pending_write,
                "verdicts": {
                    "EXACT_MATCH": write_exact,
                    "NOISE_ONLY_DIFF": write_noise,
                    "BUSINESS_MISMATCH": write_mismatch,
                    "SHADOW_MISSING_OR_TIMEOUT": write_timeout,
                },
            },
        },
    }


def _make_report(stats: dict, mismatches: list[dict] | None = None) -> dict:
    items = list(mismatches or [])
    return {
        "summary": stats["by_traffic_type"],
        "mismatch_count": len(items),
        "mismatches": items,
    }


def test_replica_views_consistent_passes_when_identical_and_fails_on_divergence() -> None:
    mod = _load_script_module("verify_multi_replica_slice1")
    st1 = _make_stats(read_exact=200, write_exact=3)
    st2 = _make_stats(read_exact=200, write_exact=3)
    rep1 = _make_report(st1, [])
    rep2 = _make_report(st2, [])

    mod.assert_replica_views_consistent([st1, st2], [rep1, rep2])

    st_diverged = _make_stats(read_exact=199, write_exact=3)
    with pytest.raises(AssertionError, match="stats mismatch"):
        mod.assert_replica_views_consistent([st1, st_diverged], [rep1, rep2])

    rep_diverged = _make_report(st2, [{"request_id": "r-1", "verdict": "BUSINESS_MISMATCH"}])
    with pytest.raises(AssertionError, match="report mismatch"):
        mod.assert_replica_views_consistent([st1, st2], [rep1, rep_diverged])


def test_assert_stats_zeroed_passes_when_all_zero_and_fails_otherwise() -> None:
    mod = _load_script_module("verify_multi_replica_slice1_zero")
    zero_st = _make_stats()
    zero_rep = _make_report(zero_st, [])

    mod.assert_stats_zeroed([zero_st, zero_st], [zero_rep, zero_rep])

    nonzero_st = _make_stats(read_exact=1)
    with pytest.raises(AssertionError, match="not zeroed"):
        mod.assert_stats_zeroed([zero_st, nonzero_st], [zero_rep, zero_rep])


def test_assert_scaling_verdicts_checks_pairing_rate_exact_count_and_zero_duplicates() -> None:
    mod = _load_script_module("verify_multi_replica_slice2_verdicts")
    read_sent = 210
    write_sent = 3
    st = _make_stats(read_exact=205, read_noise=5, write_exact=3)
    results = [
        {"request_id": f"r-{i}", "traffic_type": "read", "verdict": "EXACT_MATCH"}
        for i in range(read_sent)
    ] + [
        {"request_id": f"w-{i}", "traffic_type": "write", "verdict": "EXACT_MATCH"}
        for i in range(write_sent)
    ]

    metrics = mod.assert_scaling_verdicts(read_sent, write_sent, st, results)
    assert metrics["read_pairing_rate"] == 1.0
    assert metrics["write_pairing_rate"] == 1.0
    assert metrics["total_verdicts"] == read_sent + write_sent
    assert metrics["duplicate_verdicts"] == 0

    # Duplicate request_id in results must fail
    dup_results = list(results)
    dup_results[-1] = {"request_id": "r-0", "traffic_type": "read", "verdict": "EXACT_MATCH"}
    with pytest.raises(AssertionError, match="Duplicate"):
        mod.assert_scaling_verdicts(read_sent, write_sent, st, dup_results)

    # Extra verdict (total > sent) must fail
    st_dup_count = _make_stats(read_exact=206, read_noise=5, write_exact=3)
    with pytest.raises(AssertionError, match="strictly equal"):
        mod.assert_scaling_verdicts(read_sent, write_sent, st_dup_count, results)

    # Below 99.5% pairing rate must fail
    st_low_rate = _make_stats(read_exact=200, read_timeout=10, write_exact=3)
    with pytest.raises(AssertionError, match="pairing rate"):
        mod.assert_scaling_verdicts(read_sent, write_sent, st_low_rate, results)


def test_assert_timeout_isolation_checks_primary_200_single_timeout_uri_and_traffic_type() -> None:
    mod = _load_script_module("verify_multi_replica_slice2_timeout")
    timeout_item = {
        "request_id": "req-timeout-1",
        "uri": "/legacy/api/orders/9001",
        "traffic_type": "read",
        "verdict": "SHADOW_MISSING_OR_TIMEOUT",
        "reason": "candidate_missing_within_ttl",
    }
    st = _make_stats(read_timeout=1)
    rep = _make_report(st, [timeout_item])
    res_payload = {"count": 1, "results": [timeout_item]}

    mod.assert_timeout_isolation(
        req_id="req-timeout-1",
        expected_uri_fragment="/legacy/api/orders/9001",
        expected_traffic_type="read",
        primary_status=200,
        primary_elapsed_sec=0.12,
        replica_stats=[st, st],
        replica_reports=[rep, rep],
        replica_timeout_results=[res_payload, res_payload],
    )

    # Primary blocked by Candidate delay must fail
    with pytest.raises(AssertionError, match="Primary"):
        mod.assert_timeout_isolation(
            req_id="req-timeout-1",
            expected_uri_fragment="/legacy/api/orders/9001",
            expected_traffic_type="read",
            primary_status=200,
            primary_elapsed_sec=3.2,
            replica_stats=[st, st],
            replica_reports=[rep, rep],
            replica_timeout_results=[res_payload, res_payload],
        )

    # Duplicate timeout verdicts across cluster must fail
    st_dup = _make_stats(read_timeout=2)
    rep_dup = _make_report(st_dup, [timeout_item, timeout_item])
    res_dup = {"count": 2, "results": [timeout_item, timeout_item]}
    with pytest.raises(AssertionError, match="SHADOW_MISSING_OR_TIMEOUT"):
        mod.assert_timeout_isolation(
            req_id="req-timeout-1",
            expected_uri_fragment="/legacy/api/orders/9001",
            expected_traffic_type="read",
            primary_status=200,
            primary_elapsed_sec=0.12,
            replica_stats=[st_dup, st_dup],
            replica_reports=[rep_dup, rep_dup],
            replica_timeout_results=[res_dup, res_dup],
        )


def test_run_multi_replica_verification_end_to_end_via_http_seam(monkeypatch) -> None:
    mod = _load_script_module("verify_multi_replica_slice3_e2e")

    behavior = {"mode": "match"}
    req_counter = {"n": 0}
    verdicts: list[dict] = []
    reset_targets: list[str] = []

    def fake_reset_via_http(primary_admin: str, candidate_admin: str) -> dict:
        return {"primary": {"count": 1}, "candidate": {"count": 1}}

    def _build_stats() -> dict:
        read_items = [v for v in verdicts if v["traffic_type"] == "read"]
        write_items = [v for v in verdicts if v["traffic_type"] == "write"]

        def _cnt(items: list[dict], vname: str) -> int:
            return sum(1 for item in items if item["verdict"] == vname)

        return _make_stats(
            read_exact=_cnt(read_items, "EXACT_MATCH"),
            read_noise=_cnt(read_items, "NOISE_ONLY_DIFF"),
            read_mismatch=_cnt(read_items, "BUSINESS_MISMATCH"),
            read_timeout=_cnt(read_items, "SHADOW_MISSING_OR_TIMEOUT"),
            write_exact=_cnt(write_items, "EXACT_MATCH"),
            write_noise=_cnt(write_items, "NOISE_ONLY_DIFF"),
            write_mismatch=_cnt(write_items, "BUSINESS_MISMATCH"),
            write_timeout=_cnt(write_items, "SHADOW_MISSING_OR_TIMEOUT"),
        )

    def _record_request(uri: str, traffic_type: str) -> str:
        req_counter["n"] += 1
        req_id = f"mr-req-{req_counter['n']}"
        if behavior["mode"] == "slow":
            verdict = "SHADOW_MISSING_OR_TIMEOUT"
        else:
            verdict = "EXACT_MATCH"
        verdicts.append(
            {
                "request_id": req_id,
                "uri": uri,
                "traffic_type": traffic_type,
                "verdict": verdict,
            }
        )
        return req_id

    def fake_http_json(url: str, method: str = "GET", body: dict | None = None) -> tuple[int, dict, dict]:
        if url.endswith("/_mock/behavior") and method == "POST":
            behavior["mode"] = (body or {}).get("mode", "match")
            return 200, {}, {"status": "updated", "mode": behavior["mode"]}
        if url.endswith("/_mock/reset") and method == "POST":
            behavior["mode"] = "match"
            return 200, {}, {"status": "reset", "mode": "match"}
        if url.endswith("/_side-effects/reset") and method == "POST":
            return 200, {}, {"status": "reset"}
        if url.endswith("/reset") and method == "POST":
            reset_targets.append(url)
            verdicts.clear()
            return 200, {}, {"status": "reset"}
        if url.endswith("/_mock/stats"):
            return 200, {}, {"write_requests": 0, "mode": behavior["mode"]}
        if url.endswith("/_side-effects/stats"):
            return 200, {}, {"real_external_calls": 0}
        if "/legacy/api/orders/warmup" in url:
            return 200, {}, {"orderId": "warmup"}
        if "/legacy/api/orders" in url:
            uri = "/" + url.split("://", 1)[1].split("/", 1)[1]
            if method == "GET":
                req_id = _record_request(uri, "read")
                return 200, {"x-request-id": req_id}, {"orderId": "1001"}
            req_id = _record_request(uri, "write")
            return 200, {"x-request-id": req_id}, {"orderId": "10001"}
        if url.endswith("/stats"):
            return 200, {}, _build_stats()
        if "/report" in url:
            st = _build_stats()
            mismatches = [v for v in verdicts if v["verdict"] in ("BUSINESS_MISMATCH", "SHADOW_MISSING_OR_TIMEOUT")]
            return 200, {}, _make_report(st, mismatches)
        if "/results" in url:
            filtered = list(verdicts)
            if "traffic_type=read" in url:
                filtered = [v for v in filtered if v["traffic_type"] == "read"]
            elif "traffic_type=write" in url:
                filtered = [v for v in filtered if v["traffic_type"] == "write"]
            if "verdict=SHADOW_MISSING_OR_TIMEOUT" in url:
                filtered = [v for v in filtered if v["verdict"] == "SHADOW_MISSING_OR_TIMEOUT"]
            return 200, {}, {"count": len(filtered), "results": filtered}
        raise AssertionError(f"Unexpected URL: {method} {url}")

    def fake_http_raw(url: str, method: str = "GET") -> tuple[int, dict, str]:
        assert "/legacy/order/detail.jsp" in url
        uri = "/" + url.split("://", 1)[1].split("/", 1)[1]
        req_id = _record_request(uri, "read")
        return 200, {"x-request-id": req_id}, "<html><table><tr><td>1001</td></tr></table></html>"

    def fake_publish_unpaired(req_id: str, uri: str, **_kwargs) -> None:
        verdicts.append(
            {
                "request_id": req_id,
                "uri": uri,
                "traffic_type": "read",
                "verdict": "SHADOW_MISSING_OR_TIMEOUT",
                "reason": "candidate_missing_within_ttl",
            }
        )

    monkeypatch.setattr(mod, "reset_via_http", fake_reset_via_http)
    monkeypatch.setattr(mod, "http_json", fake_http_json)
    monkeypatch.setattr(mod, "http_raw", fake_http_raw)
    monkeypatch.setattr(mod, "publish_unpaired_primary_event", fake_publish_unpaired)
    monkeypatch.setattr(mod.time, "sleep", lambda _s: None)

    summary = mod.run_multi_replica_verification(read_json_count=160, read_jsp_count=50, write_chains=1, concurrency=4)
    assert summary["scaling"]["read_sent"] == 210
    assert summary["scaling"]["write_sent"] == 3
    assert summary["scaling"]["read_pairing_rate"] == 1.0
    assert summary["scaling"]["write_pairing_rate"] == 1.0
    assert summary["scaling"]["duplicate_verdicts"] == 0
    assert summary["timeout_isolation"]["shadow_missing_count"] == 1
    assert any("18083/reset" in t for t in reset_targets)
    assert any("18085/reset" in t for t in reset_targets)
