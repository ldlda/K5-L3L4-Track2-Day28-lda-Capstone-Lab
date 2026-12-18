"""MCP Knowledge Server (mcp-knowledge, port 28113).

Tools: search_documents, get_document.
Embeds queries via LiteLLM alias `embed` (384-dim) and filters Qdrant by caller's role in-query.
"""
from __future__ import annotations

import contextlib
import contextvars
import os
from typing import Any

import httpx
from mcp.server.fastmcp import FastMCP
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from qdrant_client import QdrantClient
from qdrant_client.http import models as qmodels
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, PlainTextResponse
from starlette.routing import Mount, Route

from auth import allowed_doc_roles, check_tool_permission, verify_auth_header

LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000")
LITELLM_API_KEY = os.environ.get("LITELLM_API_KEY", os.environ.get("LITELLM_MASTER_KEY", ""))
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")
QDRANT_API_KEY = os.environ["QDRANT_API_KEY"]

_AUTH_HEADER: contextvars.ContextVar[str | None] = contextvars.ContextVar("auth_header", default=None)

MCP_CALLS = Counter("day28_mcp_calls_total", "MCP tool calls", ["server", "tool", "outcome"])
TOOL_DENIED = Counter("day28_agent_tool_denied_total", "Tool calls denied by RBAC", ["tool", "role"])

mcp = FastMCP("mcp-knowledge", stateless_http=True, json_response=True)


def _authorize(tool_name: str) -> dict[str, Any]:
    claims = verify_auth_header(_AUTH_HEADER.get())
    role = claims["role"]
    if not check_tool_permission(role, tool_name):
        TOOL_DENIED.labels(tool=tool_name, role=role).inc()
        MCP_CALLS.labels(server="mcp-knowledge", tool=tool_name, outcome="denied").inc()
        raise PermissionError(f"403 Forbidden: role '{role}' cannot call '{tool_name}'")
    return claims


def _embed_query(text: str) -> list[float]:
    with httpx.Client(timeout=30.0) as client:
        resp = client.post(
            f"{LITELLM_URL}/v1/embeddings",
            headers={"Authorization": f"Bearer {LITELLM_API_KEY}"},
            json={"model": "embed", "input": [text]},
        )
        resp.raise_for_status()
        vec = resp.json()["data"][0]["embedding"]
        if len(vec) != 384:
            raise RuntimeError(f"Expected 384-dim embedding, got {len(vec)}")
        return vec


@mcp.tool()
def search_documents(query: str, top_k: int = 5, category: str | None = None) -> dict[str, Any]:
    """Tìm kiếm ngữ nghĩa trong kho tài liệu chính sách nội bộ (Qdrant) có lọc theo vai trò người gọi.
    Tham số: query (câu hỏi tiếng Việt), top_k (1..10, mặc định 5), category (tùy chọn: credit|order|data|ops|privacy|agent|vendor).
    Quyền: viewer, analyst, admin, research."""
    claims = _authorize("search_documents")
    role = claims["role"]
    if not query or not query.strip():
        raise ValueError("query không được rỗng")
    top_k = max(1, min(int(top_k), 10))
    vec = _embed_query(query.strip())

    must_filters: list[qmodels.Condition] = [
        qmodels.FieldCondition(
            key="min_role",
            match=qmodels.MatchAny(any=allowed_doc_roles(role)),
        )
    ]
    if category:
        must_filters.append(
            qmodels.FieldCondition(
                key="category",
                match=qmodels.MatchValue(value=category),
            )
        )

    qc = QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY, timeout=20.0)
    res = qc.query_points(
        collection_name="docs",
        query=vec,
        query_filter=qmodels.Filter(must=must_filters),
        limit=top_k,
        with_payload=True,
    )
    hits = []
    for pt in res.points:
        p = pt.payload or {}
        hits.append({
            "doc_id": p.get("doc_id") or p.get("id"),
            "title": p.get("title"),
            "category": p.get("category"),
            "min_role": p.get("min_role"),
            "score": round(float(pt.score), 4),
            "content": p.get("content"),
        })
    MCP_CALLS.labels(server="mcp-knowledge", tool="search_documents", outcome="ok").inc()
    return {"query": query, "role": role, "count": len(hits), "documents": hits}


@mcp.tool()
def get_document(doc_id: str) -> dict[str, Any]:
    """Đọc toàn văn một tài liệu chính sách theo mã doc_id (vd 'DOC-CREDIT-01', 'DOC-VENDOR-07').
    Tự động kiểm tra quyền min_role trực tiếp trong Qdrant.
    Quyền: viewer, analyst, admin, research."""
    claims = _authorize("get_document")
    role = claims["role"]
    if not doc_id or not doc_id.strip():
        raise ValueError("doc_id không được rỗng")
    qc = QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY, timeout=20.0)
    pts, _ = qc.scroll(
        collection_name="docs",
        scroll_filter=qmodels.Filter(
            must=[
                qmodels.FieldCondition(key="doc_id", match=qmodels.MatchValue(value=doc_id.strip())),
                qmodels.FieldCondition(key="min_role", match=qmodels.MatchAny(any=allowed_doc_roles(role))),
            ]
        ),
        limit=1,
        with_payload=True,
    )
    if not pts:
        MCP_CALLS.labels(server="mcp-knowledge", tool="get_document", outcome="not_found").inc()
        return {"error": f"Không tìm thấy tài liệu '{doc_id}' hoặc vai trò '{role}' không có quyền xem."}
    p = pts[0].payload or {}
    MCP_CALLS.labels(server="mcp-knowledge", tool="get_document", outcome="ok").inc()
    return {
        "doc_id": p.get("doc_id") or p.get("id"),
        "title": p.get("title"),
        "category": p.get("category"),
        "min_role": p.get("min_role"),
        "content": p.get("content"),
    }


async def health(_request: Request) -> JSONResponse:
    return JSONResponse({"status": "ok", "service": "mcp-knowledge"})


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
