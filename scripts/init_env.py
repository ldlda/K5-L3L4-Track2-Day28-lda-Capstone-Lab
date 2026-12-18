#!/usr/bin/env python3
"""Idempotent .env initializer for vin-day28.

Generates cryptographically random secrets (>= 32 hex chars) for any missing
keys in .env without overwriting existing values. Sets file mode 0600.
"""
from __future__ import annotations

import base64
import os
import secrets
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
ENV_PATH = ROOT / ".env"

HEX_KEYS = [
    "PG_ADMIN_PASSWORD",
    "CDC_PASSWORD",
    "INGEST_DB_PASSWORD",
    "APP_DB_PASSWORD",
    "AIRFLOW_DB_PASSWORD",
    "LITELLM_DB_PASSWORD",
    "LANGFUSE_DB_PASSWORD",
    "AGENT_DB_PASSWORD",
    "MINIO_ROOT_PASSWORD",
    "QDRANT_API_KEY",
    "LITELLM_MASTER_KEY",
    "LITELLM_SALT_KEY",
    "JWT_SECRET",
    "PIPELINE_TOKEN",
    "SANDBOX_TOKEN",
    "A2A_TOKEN",
    "ANALYST_PASSWORD",
    "VIEWER_PASSWORD",
    "REDIS_PASSWORD",
    "CLICKHOUSE_PASSWORD",
    "AIRFLOW_ADMIN_PASSWORD",
    "GRAFANA_ADMIN_PASSWORD",
    "LANGFUSE_NEXTAUTH_SECRET",
    "LANGFUSE_SALT",
    "LANGFUSE_INIT_USER_PASSWORD",
]


def detect_docker_sock() -> str:
    env_sock = os.environ.get("DOCKER_SOCK")
    if env_sock:
        try:
            if os.access(env_sock, os.R_OK | os.W_OK):
                return env_sock
        except OSError:
            pass
    uid = os.getuid()
    candidates = [
        "/var/run/docker.sock",
        f"/run/user/{uid}/podman/podman.sock",
    ]
    for path in candidates:
        try:
            if os.path.exists(path) and os.access(path, os.R_OK | os.W_OK):
                return path
        except OSError:
            continue
    return f"/run/user/{uid}/podman/podman.sock"


def parse_env(path: Path) -> dict[str, str]:
    data: dict[str, str] = {}
    if not path.exists():
        return data
    for raw in path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, v = line.split("=", 1)
        data[k.strip()] = v.strip()
    return data


def main() -> None:
    existing = parse_env(ENV_PATH)
    changed = False

    def ensure(key: str, gen) -> None:
        nonlocal changed
        if not existing.get(key):
            existing[key] = gen()
            changed = True

    ensure("MINIO_ROOT_USER", lambda: "minioadmin")
    for k in HEX_KEYS:
        if k == "LITELLM_MASTER_KEY":
            ensure(k, lambda: "sk-litellm-" + secrets.token_hex(16))
        else:
            ensure(k, lambda: secrets.token_hex(16))

    ensure("AIRFLOW_FERNET_KEY", lambda: base64.urlsafe_b64encode(secrets.token_bytes(32)).decode())
    ensure("LANGFUSE_ENCRYPTION_KEY", lambda: secrets.token_hex(32))
    ensure("LANGFUSE_INIT_PROJECT_PUBLIC_KEY", lambda: "pk-lf-" + secrets.token_hex(16))
    ensure("LANGFUSE_INIT_PROJECT_SECRET_KEY", lambda: "sk-lf-" + secrets.token_hex(16))
    ensure("DOCKER_SOCK", detect_docker_sock)

    ordered_keys = list(existing.keys())
    content = "\n".join(f"{k}={existing[k]}" for k in ordered_keys) + "\n"
    if changed or not ENV_PATH.exists():
        ENV_PATH.write_text(content, encoding="utf-8")
    os.chmod(ENV_PATH, 0o600)
    print(f".env ready ({len(existing)} keys, mode 0600, DOCKER_SOCK={existing['DOCKER_SOCK']})")


if __name__ == "__main__":
    main()
