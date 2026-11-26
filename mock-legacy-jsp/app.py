"""Mock legacy JSP service acting as the Primary upstream."""

from datetime import datetime, timezone
import uuid
from fastapi import FastAPI, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse

app = FastAPI(title="Mock Legacy JSP (Primary)")


def _build_order(order_id: str) -> dict:
    """Build deterministic order payload plus dynamic noise fields."""
    return {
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


@app.get("/legacy/api/orders/{order_id}")
async def get_order(order_id: str, request: Request) -> JSONResponse:
    """Return legacy JSON order payload."""
    payload = _build_order(order_id)
    req_id = request.headers.get("x-request-id", "")
    return JSONResponse(content=payload, headers={"X-Primary-Req-Id": req_id})


@app.api_route("/legacy/api/orders/{order_id}", methods=["POST", "PUT", "DELETE"])
async def write_order(order_id: str, request: Request) -> JSONResponse:
    """Simulate legacy state-mutating write endpoint."""
    body = await request.body()
    return JSONResponse(
        content={
            "ok": True,
            "orderId": order_id,
            "method": request.method,
            "bytes": len(body),
            "serverTime": datetime.now(timezone.utc).isoformat(),
        }
    )


@app.get("/legacy/order/detail.jsp", response_class=HTMLResponse)
async def get_order_detail_jsp(id: str = Query(default="1001")) -> HTMLResponse:
    """Return legacy JSP HTML table for semantic HTML-to-JSON diffing."""
    now = datetime.now(timezone.utc).isoformat()
    html = f"""<!DOCTYPE html>
<html lang="zh-Hant">
<head><meta charset="utf-8"><title>Order Detail {id}</title></head>
<body>
  <h1>訂單明細</h1>
  <span data-field="generatedAt">{now}</span>
  <table id="order-table">
    <tr><th>欄位</th><th>值</th></tr>
    <tr><td>訂單編號</td><td data-field="orderId">{id}</td></tr>
    <tr><td>金額</td><td data-field="amount">1050</td></tr>
    <tr><td>狀態</td><td data-field="status">PAID</td></tr>
  </table>
</body>
</html>"""
    return HTMLResponse(content=html)
