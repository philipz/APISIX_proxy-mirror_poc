#!/usr/bin/env python3
"""Stage 4 APISIX Write route traffic-split config builder and instant rollback switcher."""

import argparse
import copy
from pathlib import Path
import yaml

REPO_ROOT = Path(__file__).resolve().parent.parent
DEFAULT_BASE_CONFIG = REPO_ROOT / "conf" / "apisix.yaml"
DEFAULT_STAGE4_CONFIG = REPO_ROOT / "conf" / "apisix-stage4-canary.yaml"

WRITE_ROUTE_ID = "order-write-primary-only"
PRIMARY_UPSTREAM_ID = "legacy-jsp-upstream"
CANDIDATE_UPSTREAM_ID = "springboot-upstream"
DEFAULT_CANARY_HEADER = "X-Canary-Write"
DEFAULT_CANARY_HEADER_VALUE = "always"


def _header_to_nginx_var(header_name: str) -> str:
    return "http_" + header_name.strip().lower().replace("-", "_")


def build_stage4_apisix_config(
    candidate_weight: int = 10,
    enable_header_routing: bool = True,
    canary_header: str = DEFAULT_CANARY_HEADER,
    canary_header_value: str = DEFAULT_CANARY_HEADER_VALUE,
    base_config_path: Path | str = DEFAULT_BASE_CONFIG,
) -> dict:
    """Build an APISIX 3.x Standalone config with Stage 4 write traffic-split rules."""
    if not (0 <= candidate_weight <= 100):
        raise ValueError(f"candidate_weight must be between 0 and 100, got {candidate_weight}")

    raw = Path(base_config_path).read_text(encoding="utf-8")
    config = copy.deepcopy(yaml.safe_load(raw))

    write_route = None
    for route in config.get("routes", []):
        if route.get("id") == WRITE_ROUTE_ID:
            write_route = route
            break
    if write_route is None:
        raise ValueError(f"Route {WRITE_ROUTE_ID!r} not found in {base_config_path}")

    plugins = write_route.setdefault("plugins", {})
    # Guardrail: Write route must never enable proxy-mirror
    plugins.pop("proxy-mirror", None)

    rules: list[dict] = []
    if enable_header_routing:
        rules.append(
            {
                "match": [
                    {
                        "vars": [
                            [_header_to_nginx_var(canary_header), "==", canary_header_value]
                        ]
                    }
                ],
                "weighted_upstreams": [
                    {
                        "upstream_id": CANDIDATE_UPSTREAM_ID,
                        "weight": 100,
                    }
                ],
            }
        )

    primary_weight = 100 - candidate_weight
    rules.append(
        {
            "weighted_upstreams": [
                {
                    "upstream_id": CANDIDATE_UPSTREAM_ID,
                    "weight": candidate_weight,
                },
                {
                    # Omitting upstream_id routes to the route's default upstream_id (legacy-jsp-upstream)
                    "weight": primary_weight,
                },
            ]
        }
    )

    plugins["traffic-split"] = {"rules": rules}
    return config


def render_apisix_yaml(config: dict) -> str:
    """Render an APISIX Standalone YAML string terminated with #END."""
    dumped = yaml.safe_dump(config, sort_keys=False, allow_unicode=True)
    return dumped.rstrip() + "\n#END\n"


def write_stage4_config(
    output_path: Path | str = DEFAULT_STAGE4_CONFIG,
    candidate_weight: int = 10,
    enable_header_routing: bool = True,
    canary_header: str = DEFAULT_CANARY_HEADER,
    canary_header_value: str = DEFAULT_CANARY_HEADER_VALUE,
    base_config_path: Path | str = DEFAULT_BASE_CONFIG,
) -> Path:
    """Generate and persist Stage 4 APISIX Standalone YAML config."""
    cfg = build_stage4_apisix_config(
        candidate_weight=candidate_weight,
        enable_header_routing=enable_header_routing,
        canary_header=canary_header,
        canary_header_value=canary_header_value,
        base_config_path=base_config_path,
    )
    out = Path(output_path)
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(render_apisix_yaml(cfg), encoding="utf-8")
    return out


def select_write_upstream(
    config: dict,
    headers: dict[str, str] | None = None,
    bucket: int = 0,
) -> str:
    """Evaluate APISIX traffic-split rules on the write route for deterministic testing.

    `bucket` represents a uniform 0..99 traffic slot for weighted routing.
    """
    if not (0 <= bucket < 100):
        raise ValueError(f"bucket must be in 0..99, got {bucket}")

    write_route = next(r for r in config.get("routes", []) if r.get("id") == WRITE_ROUTE_ID)
    default_upstream = write_route["upstream_id"]
    ts_cfg = write_route.get("plugins", {}).get("traffic-split")
    if not ts_cfg:
        return default_upstream

    lowered_headers = {k.lower(): v for k, v in (headers or {}).items()}

    for rule in ts_cfg.get("rules", []):
        match_blocks = rule.get("match")
        matched = True
        if match_blocks:
            matched = False
            for block in match_blocks:
                vars_exprs = block.get("vars", [])
                block_ok = True
                for var_name, op, expected in vars_exprs:
                    if var_name.startswith("http_"):
                        hdr_key = var_name[len("http_"):].replace("_", "-")
                        actual = lowered_headers.get(hdr_key)
                    else:
                        actual = None
                    if op == "==" and actual != expected:
                        block_ok = False
                        break
                    if op != "==":
                        block_ok = False
                        break
                if block_ok:
                    matched = True
                    break

        if not matched:
            continue

        weighted = rule.get("weighted_upstreams", [])
        total_weight = sum(int(item.get("weight", 0)) for item in weighted)
        if total_weight <= 0:
            return default_upstream

        scaled_slot = (bucket * total_weight) // 100
        cumulative = 0
        for item in weighted:
            weight = int(item.get("weight", 0))
            if weight <= 0:
                continue
            cumulative += weight
            if scaled_slot < cumulative:
                return item.get("upstream_id") or default_upstream

        return default_upstream

    return default_upstream


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Generate or switch Stage 4 APISIX write traffic-split configuration."
    )
    parser.add_argument(
        "--candidate-weight",
        type=int,
        default=10,
        help="Percentage weight (0-100) routed to Candidate (springboot-upstream).",
    )
    parser.add_argument(
        "--disable-header-routing",
        action="store_true",
        help="Disable X-Canary-Write header override rule.",
    )
    parser.add_argument(
        "--rollback",
        action="store_true",
        help="Instant rollback preset: 0% Candidate weight and disable header routing (100% Primary).",
    )
    parser.add_argument(
        "--base-config",
        default=str(DEFAULT_BASE_CONFIG),
        help="Base APISIX Standalone YAML path.",
    )
    parser.add_argument(
        "--output",
        default=str(DEFAULT_STAGE4_CONFIG),
        help="Output APISIX Standalone YAML path.",
    )
    args = parser.parse_args()

    candidate_weight = 0 if args.rollback else args.candidate_weight
    enable_header = False if args.rollback else (not args.disable_header_routing)
    out = write_stage4_config(
        output_path=args.output,
        candidate_weight=candidate_weight,
        enable_header_routing=enable_header,
        base_config_path=args.base_config,
    )
    mode_label = "ROLLBACK (100% Primary)" if args.rollback else f"CANARY ({candidate_weight}% Candidate / {100 - candidate_weight}% Primary, header={enable_header})"
    print(f"Wrote {out} [{mode_label}]")


if __name__ == "__main__":
    main()
