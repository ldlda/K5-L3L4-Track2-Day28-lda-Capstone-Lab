"""MCP Actions Server (mcp-actions, port 28114).

Tools: create_credit_request (idempotent, analyst/admin ONLY).
Independently verifies caller JWT from Authorization header on every call.
"""
from __future__ import annotations

import contextlib
import contextvars
import hashlib
import os
import re
from typing import Any

import psycopg
from mcp.server.fastmcp import FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse
from starlette.routing import Mount, Route

from auth import check_tool_permission, verify_auth_header

PG_APP_DSN = os.environ["PG_APP_DSN"]

_AUTH_HEADER: contextvars.ContextVar[str | None] = contextvars.ContextVar("auth_header", default=None)

MCP_CALLS = Counter("day28_mcp_calls_total", "MCP tool calls", ["server", "tool", "outcome"])
TOOL_DENIED = Counter("day28_agent_tool_denied_total", "Tool calls denied by RBAC", ["tool", "role"])

mcp = FastMCP("mcp-actions", stateless_http=True, json_response=True)


def _authorize(tool_name: str) -> dict[str, Any]:
    claims = verify_auth_header(_AUTH_HEADER.get())
    role = claims["role"]
    if not check_tool_permission(role, tool_name):
        TOOL_DENIED.labels(tool=tool_name, role=role).inc()
        MCP_CALLS.labels(server="mcp-actions", tool=tool_name, outcome="denied").inc()
        raise PermissionError(f"403 Forbidden: role '{role}' cannot call '{tool_name}'")
    return claims


def _derive_request_id(idempotency_key: str) -> str:
    h = int(hashlib.sha256(idempotency_key.encode("utf-8")).hexdigest()[:8], 16)
    num = 500000 + (h % 499999)
    return f"R-{num}"


@mcp.tool()
def create_credit_request(
    account_id: str,
    requested_vnd: int,
    reason: str,
    idempotency_key: str,
) -> dict[str, Any]:
    """Tạo yêu cầu nâng hạn mức tín dụng vào bảng erp.credit_requests (idempotent).
    CHỈ dành cho vai trò analyst và admin; viewer bị từ chối 403.
    Tham số:
    - account_id: mã khách hàng dạng C-<số> (phải tồn tại trong crm.accounts)
    - requested_vnd: số tiền VND (0 < requested_vnd <= 5.000.000.000)
    - reason: lý do đề xuất (không rỗng)
    - idempotency_key: khóa chống trùng dài 8-80 ký tự."""
    _authorize("create_credit_request")

    if not account_id or not re.match(r"^C-[0-9]+$", account_id):
        raise ValueError("account_id phải có dạng C-<số>")
    req_amount = int(requested_vnd)
    if req_amount <= 0 or req_amount > 5_000_000_000:
        raise ValueError("requested_vnd phải thỏa 0 < requested_vnd <= 5.000.000.000")
    if not reason or not reason.strip():
        raise ValueError("reason không được rỗng")
    if not idempotency_key or not (8 <= len(idempotency_key) <= 80):
        raise ValueError("idempotency_key phải có độ dài từ 8 đến 80 ký tự")

    req_id = _derive_request_id(idempotency_key)

    with psycopg.connect(PG_APP_DSN, autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute("SELECT id FROM crm.accounts WHERE id = %s", (account_id,))
            if cur.fetchone() is None:
                MCP_CALLS.labels(server="mcp-actions", tool="create_credit_request", outcome="error").inc()
                raise ValueError(f"Khách hàng '{account_id}' không tồn tại trong crm.accounts")

            cur.execute(
                """
                INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at)
                VALUES (%s, %s, %s, %s, 'submitted', %s, now())
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING id, status
                """,
                (req_id, account_id, req_amount, reason.strip(), idempotency_key),
            )
            inserted = cur.fetchone()
            if inserted:
                conn.commit()
                MCP_CALLS.labels(server="mcp-actions", tool="create_credit_request", outcome="ok").inc()
                return {
                    "request_id": inserted[0],
                    "account_id": account_id,
                    "requested_vnd": req_amount,
                    "status": inserted[1],
                    "created": True,
                    "idempotent_replay": False,
                }

            cur.execute(
                "SELECT id, account_id, requested_vnd, status FROM erp.credit_requests WHERE idempotency_key = %s",
                (idempotency_key,),
            )
            existing = cur.fetchone()
            conn.commit()
            if not existing:
                raise RuntimeError("Idempotency conflict could not be resolved")
            MCP_CALLS.labels(server="mcp-actions", tool="create_credit_request", outcome="replay").inc()
            return {
                "request_id": existing[0],
                "account_id": existing[1],
                "requested_vnd": int(existing[2]),
                "status": existing[3],
                "created": False,
                "idempotent_replay": True,
            }


async def health(_request: Request) -> JSONResponse:
    return JSONResponse({"status": "ok", "service": "mcp-actions"})


async def metrics(_request: Request) -> PlainTextResponse:
    return PlainTextResponse(generate_latest().decode("utf-8"), media_type=CONTENT_TYPE_LATEST)


class AuthContextMiddleware:
    def __init__(self, asgi_app):
        self.asgi_app = asgi_app

    async def __call__(self, scope, receive, send):
        if scope["type"] == "http":
            headers = {k.decode("latin1").lower(): v.decode("latin1") for k, v in scope.get("headers", [])}
            token = _AUTH_HEADER.set(headers.get("authorization"))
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
