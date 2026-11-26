"""Mock Spring Boot service acting as the Candidate upstream with fault injection."""

import asyncio
from datetime import datetime, timezone
from typing import Literal
import uuid
from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel

app = FastAPI(title="Mock Spring Boot (Candidate)")

_state = {
    "mode": "match",  # match | noise | mismatch | slow | error
    "delay_ms": 5000,
    "read_requests": 0,
    "write_requests": 0,
}


class BehaviorConfig(BaseModel):
    mode: Literal["match", "noise", "mismatch", "slow", "error"] = "match"
    delay_ms: int = 5000


@app.post("/_mock/behavior")
async def set_behavior(cfg: BehaviorConfig) -> dict:
    """Dynamically configure Candidate response behavior for test scenarios."""
    _state["mode"] = cfg.mode
    _state["delay_ms"] = cfg.delay_ms
    return {"status": "updated", "mode": _state["mode"], "delay_ms": _state["delay_ms"]}


@app.get("/_mock/stats")
async def get_stats() -> dict:
    """Return observed request counts to verify zero shadow writes."""
    return dict(_state)


@app.post("/_mock/reset")
async def reset_stats() -> dict:
    """Reset counters and restore default match behavior."""
    _state["mode"] = "match"
    _state["delay_ms"] = 5000
    _state["read_requests"] = 0
    _state["write_requests"] = 0
    return {"status": "reset", **_state}


async def _apply_fault_injection() -> JSONResponse | None:
    mode = _state["mode"]
    if mode == "slow":
        await asyncio.sleep(_state["delay_ms"] / 1000.0)
    elif mode == "error":
        return JSONResponse(status_code=500, content={"error": "Simulated Spring Boot 500"})
    return None


@app.get("/api/v1/orders/{order_id}")
async def get_order(order_id: str) -> JSONResponse:
    """Return Candidate order JSON payload."""
    _state["read_requests"] += 1
    fault_resp = await _apply_fault_injection()
    if fault_resp is not None:
        return fault_resp

    mode = _state["mode"]
    payload: dict = {
        "orderId": order_id,
        "customerName": f"Customer-{order_id}",
        "amount": 1000,
        "tax": 50,
        "total": 1050,
        "status": "PAID",
        "items": [{"sku": "SKU-01", "qty": 2, "price": 500}],
        "serverTime": datetime.now(timezone.utc).isoformat(),
        "traceId": str(uuid.uuid4()),
    }

    if mode == "noise":
        payload["amount"] = "1000.00"
    elif mode == "mismatch":
        payload["tax"] = 51
        payload["total"] = 1051
        payload.pop("customerName", None)

    return JSONResponse(content=payload)


@app.get("/api/v1/order/detail")
async def get_order_detail(id: str = Query(default="1001")) -> JSONResponse:
    """Return Candidate JSON corresponding to legacy /legacy/order/detail.jsp."""
    _state["read_requests"] += 1
    fault_resp = await _apply_fault_injection()
    if fault_resp is not None:
        return fault_resp

    mode = _state["mode"]
    payload = {
        "orderId": id,
        "amount": 1050,
        "status": "PAID",
        "generatedAt": datetime.now(timezone.utc).isoformat(),
    }
    if mode == "mismatch":
        payload["amount"] = 1051

    return JSONResponse(content=payload)


@app.api_route("/api/v1/orders/{order_id}", methods=["POST", "PUT", "DELETE"])
async def write_order(order_id: str, request: Request) -> JSONResponse:
    """Track any unexpected shadow write requests."""
    _state["write_requests"] += 1
    return JSONResponse(
        content={"ok": True, "orderId": order_id, "method": request.method}
    )
