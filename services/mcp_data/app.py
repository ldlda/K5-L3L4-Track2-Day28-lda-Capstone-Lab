"""MCP Data Server (mcp-data, port 28112).

Read-only tools: describe_dataset, read_crm, read_erp, query_gold, get_lineage.
Independently verifies caller JWT from Authorization header on every call.
"""
from __future__ import annotations

import contextlib
import contextvars
import os
import re
from typing import Any

import httpx
import psycopg
from mcp.server.fastmcp import FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse
from starlette.routing import Mount, Route

from auth import AuthError, check_tool_permission, verify_auth_header

PG_APP_DSN = os.environ["PG_APP_DSN"]
PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8000")
PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]

_AUTH_HEADER: contextvars.ContextVar[str | None] = contextvars.ContextVar("auth_header", default=None)

MCP_CALLS = Counter("day28_mcp_calls_total", "MCP tool calls", ["server", "tool", "outcome"])
TOOL_DENIED = Counter("day28_agent_tool_denied_total", "Tool calls denied by RBAC", ["tool", "role"])

mcp = FastMCP("mcp-data", stateless_http=True, json_response=True)

DATASET_SCHEMA = {
    "crm.accounts": {
        "description": "Danh sách khách hàng B2B thiết bị văn phòng (CRM)",
        "columns": ["id (C-xxxx)", "display_name", "region", "segment (sme|mid|enterprise)", "status (active|paused|pending)", "credit_vnd", "updated_at"],
    },
    "erp.orders": {
        "description": "Đơn hàng thiết bị văn phòng (ERP, chỉ analyst/admin)",
        "columns": ["id (O-xxxx)", "account_id", "amount_vnd", "status (draft|confirmed|paid)", "updated_at"],
    },
    "erp.credit_requests": {
        "description": "Yêu cầu nâng hạn mức tín dụng (ERP, chỉ analyst/admin)",
        "columns": ["id (R-xxxx)", "account_id", "requested_vnd", "reason", "status (submitted|approved|rejected)", "idempotency_key", "updated_at"],
    },
    "gold.account_facts": {
        "description": "Chỉ số tổng hợp theo khách hàng (Gold): hạn mức, số đơn xác nhận (confirmed+paid), tổng doanh thu xác nhận, yêu cầu mở, gold_version",
        "columns": ["account_id", "display_name", "region", "segment", "status", "credit_vnd", "confirmed_orders", "confirmed_total_vnd", "open_credit_requests", "gold_version"],
    },
    "gold.region_summary": {
        "description": "Tổng hợp doanh thu xác nhận và hạn mức theo 8 khu vực (Gold)",
        "columns": ["region", "account_count", "total_credit_vnd", "confirmed_orders", "confirmed_total_vnd", "open_credit_requests"],
    },
}


def _authorize(tool_name: str) -> dict[str, Any]:
    claims = verify_auth_header(_AUTH_HEADER.get())
    role = claims["role"]
    if not check_tool_permission(role, tool_name):
        TOOL_DENIED.labels(tool=tool_name, role=role).inc()
        MCP_CALLS.labels(server="mcp-data", tool=tool_name, outcome="denied").inc()
        raise PermissionError(f"403 Forbidden: role '{role}' cannot call '{tool_name}'")
    return claims


@mcp.tool()
def describe_dataset(name: str | None = None) -> dict[str, Any]:
    """Mô tả cấu trúc và ý nghĩa các bảng dữ liệu CRM, ERP, Gold.
    Tham số: name (tùy chọn, vd 'crm.accounts', 'gold.account_facts').
    Quyền: viewer, analyst, admin, research."""
    _authorize("describe_dataset")
    MCP_CALLS.labels(server="mcp-data", tool="describe_dataset", outcome="ok").inc()
    if name:
        if name not in DATASET_SCHEMA:
            return {"error": f"Không tìm thấy dataset '{name}'", "available": list(DATASET_SCHEMA.keys())}
        return {"dataset": name, **DATASET_SCHEMA[name]}
    return {"datasets": DATASET_SCHEMA}


@mcp.tool()
def read_crm(
    account_id: str | None = None,
    region: str | None = None,
    segment: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Đọc thông tin khách hàng từ bảng crm.accounts (tên, khu vực, phân khúc, trạng thái, hạn mức tín dụng credit_vnd).
    Tham số: account_id (vd 'C-1001'), region, segment ('sme'|'mid'|'enterprise'), limit (1..100).
    Quyền: viewer, analyst, admin."""
    _authorize("read_crm")
    limit = max(1, min(int(limit), 100))
    clauses = []
    params: list[Any] = []
    if account_id:
        if not re.match(r"^C-[0-9]+$", account_id):
            raise ValueError("account_id phải có dạng C-<số>")
        clauses.append("id = %s")
        params.append(account_id)
    if region:
        clauses.append("region = %s")
        params.append(region)
    if segment:
        if segment not in ("sme", "mid", "enterprise"):
            raise ValueError("segment phải thuộc (sme, mid, enterprise)")
        clauses.append("segment = %s")
        params.append(segment)

    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    sql = f"SELECT id, display_name, region, segment, status, credit_vnd, updated_at FROM crm.accounts {where} ORDER BY id LIMIT %s"
    params.append(limit)
    with psycopg.connect(PG_APP_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
    cols = ["id", "display_name", "region", "segment", "status", "credit_vnd", "updated_at"]
    items = []
    for r in rows:
        d = dict(zip(cols, r))
        d["updated_at"] = d["updated_at"].isoformat() if hasattr(d["updated_at"], "isoformat") else str(d["updated_at"])
        items.append(d)
    MCP_CALLS.labels(server="mcp-data", tool="read_crm", outcome="ok").inc()
    return {"count": len(items), "accounts": items}


@mcp.tool()
def read_erp(
    account_id: str | None = None,
    kind: str = "orders",
    status: str | None = None,
    limit: int = 20,
) -> dict[str, Any]:
    """Đọc dữ liệu ERP chi tiết: đơn hàng (kind='orders') hoặc yêu cầu nâng hạn mức (kind='credit_requests').
    CHỈ dành cho vai trò analyst và admin; viewer bị từ chối 403.
    Tham số: account_id (tùy chọn), kind ('orders'|'credit_requests'), status (tùy chọn), limit (1..100)."""
    _authorize("read_erp")
    if kind not in ("orders", "credit_requests"):
        raise ValueError("kind phải là 'orders' hoặc 'credit_requests'")
    limit = max(1, min(int(limit), 100))
    clauses = []
    params: list[Any] = []
    if account_id:
        if not re.match(r"^C-[0-9]+$", account_id):
            raise ValueError("account_id phải có dạng C-<số>")
        clauses.append("account_id = %s")
        params.append(account_id)
    if status:
        clauses.append("status = %s")
        params.append(status)

    where = ("WHERE " + " AND ".join(clauses)) if clauses else ""
    if kind == "orders":
        sql = f"SELECT id, account_id, amount_vnd, status, updated_at FROM erp.orders {where} ORDER BY updated_at DESC, id LIMIT %s"
        cols = ["id", "account_id", "amount_vnd", "status", "updated_at"]
    else:
        sql = f"SELECT id, account_id, requested_vnd, reason, status, idempotency_key, updated_at FROM erp.credit_requests {where} ORDER BY updated_at DESC, id LIMIT %s"
        cols = ["id", "account_id", "requested_vnd", "reason", "status", "idempotency_key", "updated_at"]
    params.append(limit)

    with psycopg.connect(PG_APP_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(sql, params)
            rows = cur.fetchall()
    items = []
    for r in rows:
        d = dict(zip(cols, r))
        d["updated_at"] = d["updated_at"].isoformat() if hasattr(d["updated_at"], "isoformat") else str(d["updated_at"])
        items.append(d)
    MCP_CALLS.labels(server="mcp-data", tool="read_erp", outcome="ok").inc()
    return {"kind": kind, "count": len(items), "rows": items}


@mcp.tool()
def query_gold(view: str = "account_facts", account_id: str | None = None) -> dict[str, Any]:
    """Truy vấn chỉ số Gold đã công bố: view='account_facts' (cần account_id) hoặc view='region_summary'.
    Kết quả luôn kèm gold_version (phiên bản Delta đã công bố).
    Quyền: viewer, analyst, admin."""
    _authorize("query_gold")
    if view not in ("account_facts", "region_summary"):
        raise ValueError("view phải là 'account_facts' hoặc 'region_summary'")
    headers = {"Authorization": f"Bearer {PIPELINE_TOKEN}"}
    with httpx.Client(timeout=30.0) as client:
        if view == "account_facts":
            if not account_id or not re.match(r"^C-[0-9]+$", account_id):
                raise ValueError("account_id (dạng C-<số>) là bắt buộc cho view='account_facts'")
            resp = client.get(f"{PIPELINE_URL}/facts/{account_id}", headers=headers)
            if resp.status_code == 404:
                return {"error": f"Không tìm thấy {account_id} trong Gold"}
            resp.raise_for_status()
            data = resp.json()
        else:
            resp = client.get(f"{PIPELINE_URL}/gold/region_summary", headers=headers)
            resp.raise_for_status()
            data = resp.json()
    MCP_CALLS.labels(server="mcp-data", tool="query_gold", outcome="ok").inc()
    return data


@mcp.tool()
def get_lineage(limit: int = 10) -> dict[str, Any]:
    """Đọc các sự kiện OpenLineage gần nhất của pipeline (kèm gold_version hiện hành).
    Quyền: viewer, analyst, admin."""
    _authorize("get_lineage")
    limit = max(1, min(int(limit), 50))
    headers = {"Authorization": f"Bearer {PIPELINE_TOKEN}"}
    with httpx.Client(timeout=30.0) as client:
        lin_resp = client.get(f"{PIPELINE_URL}/lineage/events", params={"limit": limit}, headers=headers)
        lin_resp.raise_for_status()
        pub_resp = client.get(f"{PIPELINE_URL}/publication", headers=headers)
        pub = pub_resp.json() if pub_resp.status_code == 200 else {}
    MCP_CALLS.labels(server="mcp-data", tool="get_lineage", outcome="ok").inc()
    return {
        "gold_version": pub.get("gold_version"),
        "published_at": pub.get("published_at"),
        **lin_resp.json(),
    }


async def health(_request: Request) -> JSONResponse:
    return JSONResponse({"status": "ok", "service": "mcp-data"})


async def metrics(_request: Request) -> PlainTextResponse:
    return PlainTextResponse(generate_latest().decode("utf-8"), media_type=CONTENT_TYPE_LATEST)


class AuthContextMiddleware:
    def __init__(self, asgi_app):
        self.asgi_app = asgi_app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            headers = {k.decode("latin1").lower(): v.decode("latin1") for k, v in scope.get("headers", [])}
            auth = headers.get("authorization")
            token = _AUTH_HEADER.set(auth)
            try:
                await self.asgi_app(scope, receive, send)
            finally:
                _AUTH_HEADER.reset(token)
        else:
            await self.asgi_app(scope, receive, send)


@contextlib.asynccontextmanager
async def lifespan(_app: Starlette):
    async with mcp.session_manager.run():
        yield


starlette_app = Starlette(
    routes=[
        Route("/health", health),
        Route("/metrics", metrics),
        Mount("/", app=mcp.streamable_http_app()),
    ],
    lifespan=lifespan,
)
app = AuthContextMiddleware(starlette_app)
