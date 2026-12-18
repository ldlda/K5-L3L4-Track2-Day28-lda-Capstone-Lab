"""Shared JWT HS256 verification and RBAC policy for vin-day28.

Used independently by agent-api, mcp-data, mcp-knowledge, mcp-actions, and research-agent
so each service verifies the caller's JWT without trusting upstream services.
"""
from __future__ import annotations

import os
import time
from typing import Any

import jwt

ISSUER = "vin-day28"
ALLOWED_ROLES = frozenset({"viewer", "analyst", "admin", "research"})

TOOL_ROLES: dict[str, frozenset[str]] = {
    "describe_dataset": frozenset({"viewer", "analyst", "admin", "research"}),
    "read_crm": frozenset({"viewer", "analyst", "admin"}),
    "read_erp": frozenset({"analyst", "admin"}),
    "query_gold": frozenset({"viewer", "analyst", "admin"}),
    "get_lineage": frozenset({"viewer", "analyst", "admin"}),
    "search_documents": frozenset({"viewer", "analyst", "admin", "research"}),
    "get_document": frozenset({"viewer", "analyst", "admin", "research"}),
    "create_credit_request": frozenset({"analyst", "admin"}),
    "run_python": frozenset({"viewer", "analyst", "admin"}),
    "ask_research_agent": frozenset({"analyst", "admin"}),
}

DOC_ALLOWED_MIN_ROLES: dict[str, list[str]] = {
    "viewer": ["viewer"],
    "research": ["viewer"],
    "analyst": ["viewer", "analyst"],
    "admin": ["viewer", "analyst", "admin"],
}


class AuthError(Exception):
    def __init__(self, message: str, status_code: int = 401) -> None:
        super().__init__(message)
        self.status_code = status_code


def _secret() -> str:
    sec = os.environ.get("JWT_SECRET", "")
    if not sec:
        raise RuntimeError("JWT_SECRET is not configured")
    return sec


def issue_token(sub: str, role: str, ttl_seconds: int = 3600) -> str:
    if role not in ALLOWED_ROLES:
        raise ValueError(f"Unsupported role: {role}")
    now = int(time.time())
    payload = {
        "iss": ISSUER,
        "sub": sub,
        "role": role,
        "iat": now,
        "exp": now + ttl_seconds,
    }
    return jwt.encode(payload, _secret(), algorithm="HS256")


def verify_token(token: str) -> dict[str, Any]:
    if not token:
        raise AuthError("Missing JWT token", status_code=401)
    try:
        header = jwt.get_unverified_header(token)
        if header.get("alg") != "HS256":
            raise AuthError("Unsupported JWT algorithm", status_code=401)
        claims = jwt.decode(
            token,
            _secret(),
            algorithms=["HS256"],
            issuer=ISSUER,
            options={"require": ["exp", "sub", "role", "iss"]},
        )
    except AuthError:
        raise
    except jwt.ExpiredSignatureError:
        raise AuthError("JWT token expired", status_code=401)
    except jwt.InvalidTokenError as exc:
        raise AuthError(f"Invalid JWT token: {exc}", status_code=401)

    role = claims.get("role")
    sub = claims.get("sub")
    if not sub or role not in ALLOWED_ROLES:
        raise AuthError("Forbidden: unknown role", status_code=403)
    return claims


def verify_auth_header(authorization: str | None) -> dict[str, Any]:
    if not authorization or not authorization.startswith("Bearer "):
        raise AuthError("Missing Authorization Bearer token", status_code=401)
    return verify_token(authorization[7:].strip())


def check_tool_permission(role: str, tool_name: str) -> bool:
    allowed = TOOL_ROLES.get(tool_name)
    if allowed is None:
        return False
    return role in allowed


def allowed_doc_roles(role: str) -> list[str]:
    return DOC_ALLOWED_MIN_ROLES.get(role, ["viewer"])
