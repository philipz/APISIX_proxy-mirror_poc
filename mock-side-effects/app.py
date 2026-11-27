"""Mock / No-Op Side-Effect Adapter Service capturing Primary and Candidate side effects."""

from collections import OrderedDict
from datetime import datetime, timezone
import threading
from typing import Any, Literal

from fastapi import FastAPI, HTTPException, Request

app = FastAPI(title="Mock Side-Effect Adapter Service")

MAX_CAPTURED_REQUESTS = 2000
_lock = threading.Lock()
_captured: OrderedDict[str, dict[str, list[dict[str, Any]]]] = OrderedDict()
_stats: dict[str, Any] = {
    "total_captured": 0,
    "by_role": {"primary": 0, "candidate": 0},
    "real_external_calls": 0,
}


def _record_effect(request_id: str, role: str, effect_type: str, body: dict[str, Any]) -> None:
    entry = {
        "effect_type": effect_type,
        "payload": body.get("payload", body),
        "captured_at": datetime.now(timezone.utc).isoformat(),
    }
    with _lock:
        if request_id in _captured:
            _captured.move_to_end(request_id)
        else:
            _captured[request_id] = {"primary": [], "candidate": []}
            if len(_captured) > MAX_CAPTURED_REQUESTS:
                _captured.popitem(last=False)
        _captured[request_id][role].append(entry)
        _stats["total_captured"] += 1
        _stats["by_role"][role] = _stats["by_role"].get(role, 0) + 1


async def _parse_json(request: Request) -> dict[str, Any]:
    try:
        data = await request.json()
        return data if isinstance(data, dict) else {"value": data}
    except Exception:
        return {}


@app.post("/_side-effects/capture/{role}")
async def capture_side_effect(role: Literal["primary", "candidate"], request: Request) -> dict[str, Any]:
    """Capture an intended external side-effect payload tagged by role and X-Request-Id."""
    body = await _parse_json(request)
    req_id = request.headers.get("x-request-id") or str(body.get("request_id") or "")
    if not req_id:
        raise HTTPException(status_code=400, detail="Missing X-Request-Id")

    _record_effect(req_id, role, str(body.get("effect_type", "generic")), body)
    return {"captured": True, "request_id": req_id, "role": role}


async def _handle_mock_endpoint(effect_type: str, request: Request) -> dict[str, Any]:
    body = await _parse_json(request)
    req_id = request.headers.get("x-request-id") or str(body.get("request_id") or "")
    role = (request.headers.get("x-side-effect-role") or str(body.get("role") or "candidate")).lower()
    if role not in ("primary", "candidate"):
        role = "candidate"
    if req_id:
        _record_effect(req_id, role, effect_type, body)
    return {"ok": True, "mocked": True, "effect_type": effect_type, "request_id": req_id, "role": role}


@app.post("/mock/payment/charge")
async def mock_payment_charge(request: Request) -> dict[str, Any]:
    """No-Op mock endpoint for payment gateway charges."""
    return await _handle_mock_endpoint("payment_charge", request)


@app.post("/mock/notify/order")
async def mock_notify_order(request: Request) -> dict[str, Any]:
    """No-Op mock endpoint for order notifications."""
    return await _handle_mock_endpoint("order_notification", request)


@app.post("/mock/mq/publish")
async def mock_mq_publish(request: Request) -> dict[str, Any]:
    """No-Op mock endpoint for outbound MQ events."""
    return await _handle_mock_endpoint("mq_publish", request)


@app.post("/real/external")
async def real_external_canary() -> dict[str, Any]:
    """Canary endpoint representing a real external system that must never be called in mock mode."""
    with _lock:
        _stats["real_external_calls"] += 1
    return {"ok": True, "real": True}


@app.get("/_side-effects/stats")
async def get_stats() -> dict[str, Any]:
    """Return capture statistics across roles and real-external canary count."""
    with _lock:
        return {
            "total_captured": _stats["total_captured"],
            "by_role": dict(_stats["by_role"]),
            "request_count": len(_captured),
            "real_external_calls": _stats["real_external_calls"],
        }


@app.post("/_side-effects/reset")
async def reset_side_effects() -> dict[str, Any]:
    """Clear all captured side effects and reset counters."""
    with _lock:
        _captured.clear()
        _stats["total_captured"] = 0
        _stats["by_role"] = {"primary": 0, "candidate": 0}
        _stats["real_external_calls"] = 0
    return {"status": "reset"}


@app.get("/_side-effects/{request_id}")
async def get_side_effects(request_id: str) -> dict[str, Any]:
    """Return captured primary and candidate side effects for a given X-Request-Id."""
    with _lock:
        bucket = _captured.get(request_id, {"primary": [], "candidate": []})
        return {
            "request_id": request_id,
            "primary": list(bucket["primary"]),
            "candidate": list(bucket["candidate"]),
        }
