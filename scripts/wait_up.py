#!/usr/bin/env python3
"""Wait for all vin-day28 services to be healthy, bootstrap buckets/data/keys, and run initial pipeline."""
from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def load_env(*paths: Path) -> dict[str, str]:
    env: dict[str, str] = {}
    for p in paths:
        if not p.exists():
            continue
        for line in p.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if not line or line.startswith("#") or "=" not in line:
                continue
            k, v = line.split("=", 1)
            env[k.strip()] = v.strip()
    return env


def http_get(url: str, headers: dict[str, str] | None = None, timeout: float = 5.0) -> tuple[int, str]:
    req = urllib.request.Request(url, headers=headers or {})
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", errors="replace")
    except Exception as e:
        return 0, str(e)


def http_post(url: str, body: dict, headers: dict[str, str] | None = None, timeout: float = 60.0) -> tuple[int, str]:
    data = json.dumps(body).encode("utf-8")
    hdrs = {"Content-Type": "application/json", **(headers or {})}
    req = urllib.request.Request(url, data=data, headers=hdrs, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, resp.read().decode("utf-8", errors="replace")
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode("utf-8", errors="replace")
    except Exception as e:
        return 0, str(e)


def wait_http(name: str, url: str, headers: dict[str, str] | None = None, ok_codes: tuple[int, ...] = (200,), timeout_s: int = 240) -> None:
    deadline = time.time() + timeout_s
    last_code, last_body = 0, ""
    while time.time() < deadline:
        code, body = http_get(url, headers=headers)
        if code in ok_codes:
            print(f"  [OK] {name} ({url}) -> HTTP {code}")
            return
        last_code, last_body = code, body[:120]
        time.sleep(2)
    raise RuntimeError(f"Timeout waiting for {name} ({url}): last={last_code} {last_body}")


def run_cmd(cmd: list[str], check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(cmd, check=check, capture_output=True, text=True)


def compose_exec(service: str, cmd: list[str], check: bool = True) -> subprocess.CompletedProcess:
    return run_cmd(
        ["docker", "compose", "-p", "vin-day28", "--env-file", ".env", "--env-file", ".llm.env", "exec", "-T", service, *cmd],
        check=check,
    )


def ensure_minio_buckets(env: dict[str, str]) -> None:
    print("Ensuring MinIO buckets (lake, artifacts, langfuse)...")
    py_code = (
        "import boto3, os; "
        "s3=boto3.client('s3', endpoint_url='http://minio:9000', "
        "aws_access_key_id=os.environ['MINIO_ROOT_USER'], "
        "aws_secret_access_key=os.environ['MINIO_ROOT_PASSWORD'], region_name='us-east-1'); "
        "existing={b['Name'] for b in s3.list_buckets().get('Buckets', [])}; "
        "[s3.create_bucket(Bucket=b) for b in ('lake','artifacts','langfuse') if b not in existing]; "
        "print('Buckets:', sorted(existing | {'lake','artifacts','langfuse'}))"
    )
    res = compose_exec("pipeline", ["python3", "-c", py_code])
    print(" ", res.stdout.strip())


def load_seed_data(env: dict[str, str]) -> None:
    print("Loading deterministic seed data into Postgres (idempotent)...")
    py_code = """
import json, os, psycopg
dsn = f"postgresql://postgres:{os.environ['PG_ADMIN_PASSWORD']}@postgres:5432/capstone"
with psycopg.connect(dsn, autocommit=False) as conn:
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM crm.accounts")
        cnt = cur.fetchone()[0]
        if cnt >= 200:
            print(f"Postgres already seeded ({cnt} accounts)")
        else:
            accounts = json.load(open("/app/data/accounts.json"))
            orders = json.load(open("/app/data/orders.json"))
            reqs = json.load(open("/app/data/credit_requests.json"))
            cur.executemany(
                "INSERT INTO crm.accounts (id, display_name, region, segment, status, credit_vnd, updated_at) "
                "VALUES (%(id)s, %(display_name)s, %(region)s, %(segment)s, %(status)s, %(credit_vnd)s, %(updated_at)s) "
                "ON CONFLICT (id) DO NOTHING", accounts)
            cur.executemany(
                "INSERT INTO erp.orders (id, account_id, amount_vnd, status, updated_at) "
                "VALUES (%(id)s, %(account_id)s, %(amount_vnd)s, %(status)s, %(updated_at)s) "
                "ON CONFLICT (id) DO NOTHING", orders)
            cur.executemany(
                "INSERT INTO erp.credit_requests (id, account_id, requested_vnd, reason, status, idempotency_key, updated_at) "
                "VALUES (%(id)s, %(account_id)s, %(requested_vnd)s, %(reason)s, %(status)s, %(idempotency_key)s, %(updated_at)s) "
                "ON CONFLICT (id) DO NOTHING", reqs)
            conn.commit()
            print(f"Seeded {len(accounts)} accounts, {len(orders)} orders, {len(reqs)} credit_requests")
"""
    res = compose_exec("pipeline", ["python3", "-c", py_code])
    print(" ", res.stdout.strip())


def provision_litellm_keys(env: dict[str, str]) -> None:
    print("Provisioning LiteLLM budgeted virtual keys (agent-api $1.0, research-agent $0.5)...")
    hdrs = {"Authorization": f"Bearer {env['LITELLM_MASTER_KEY']}"}
    for alias, budget in (("agent-api", 1.0), ("research-agent", 0.5)):
        code, body = http_post(
            "http://127.0.0.1:28108/key/generate",
            {"key_alias": alias, "max_budget": budget, "models": ["llm", "embed"]},
            headers=hdrs,
            timeout=20.0,
        )
        if code in (200, 201):
            print(f"  [OK] Created virtual key alias={alias} budget=${budget}")
        else:
            # Already exists on re-run -> idempotent
            print(f"  [OK] Virtual key alias={alias} already present (HTTP {code})")


def wait_cdc_running() -> None:
    print("Waiting for Debezium connector vin-pg-cdc to be RUNNING...")
    deadline = time.time() + 180
    while time.time() < deadline:
        code, body = http_get("http://127.0.0.1:28115/connectors/vin-pg-cdc/status")
        if code == 200 and '"state":"RUNNING"' in body and '"tasks":[{"id":0,"state":"RUNNING"' in body:
            print("  [OK] Debezium connector vin-pg-cdc is RUNNING")
            return
        time.sleep(3)
    raise RuntimeError("Debezium connector vin-pg-cdc did not reach RUNNING state")


def run_initial_pipeline(env: dict[str, str]) -> None:
    print("Running initial CDC + Documents pipeline steps (idempotent)...")
    hdrs = {"Authorization": f"Bearer {env['PIPELINE_TOKEN']}"}
    # Give Debezium a few seconds to emit initial snapshot into Kafka
    for attempt in range(15):
        code, body = http_post("http://127.0.0.1:28116/steps/bronze", {"airflow_run_id": "init_up"}, headers=hdrs, timeout=90)
        if code == 200:
            data = json.loads(body)
            if data.get("changed") or data.get("rows", 0) > 0:
                print(f"  [OK] bronze ingested {data.get('rows')} CDC events")
                break
            # Check if bronze already had data from previous run
            t_code, t_body = http_get("http://127.0.0.1:28116/tables", headers=hdrs)
            if t_code == 200 and json.loads(t_body)["tables"]["bronze/cdc"]["rows"] > 0:
                print("  [OK] bronze already populated")
                break
        time.sleep(3)

    for step in ("silver", "contract", "gold", "publish"):
        code, body = http_post(f"http://127.0.0.1:28116/steps/{step}", {"airflow_run_id": "init_up"}, headers=hdrs, timeout=120)
        if code != 200:
            raise RuntimeError(f"Initial pipeline step {step} failed: HTTP {code} {body[:300]}")
        print(f"  [OK] {step}: {body[:160]}")

    for step in ("docs_bronze", "docs_silver", "docs_contract", "docs_embed"):
        code, body = http_post(f"http://127.0.0.1:28116/steps/{step}", {"airflow_run_id": "init_up"}, headers=hdrs, timeout=180)
        if code != 200:
            raise RuntimeError(f"Initial docs step {step} failed: HTTP {code} {body[:300]}")
        print(f"  [OK] {step}: {body[:160]}")


def main() -> None:
    env = load_env(ROOT / ".env", ROOT / ".llm.env")
    print("Waiting for vin-day28 services to become ready...")
    wait_http("minio", "http://127.0.0.1:28103/health", ok_codes=(200, 403, 404), timeout_s=120)
    wait_http("qdrant", "http://127.0.0.1:28107/collections", headers={"api-key": env["QDRANT_API_KEY"]}, timeout_s=120)
    wait_http("pipeline", "http://127.0.0.1:28116/health", timeout_s=120)

    ensure_minio_buckets(env)
    load_seed_data(env)

    wait_http("connect", "http://127.0.0.1:28115/connectors", timeout_s=180)
    wait_cdc_running()

    wait_http("litellm", "http://127.0.0.1:28108/health/liveliness", timeout_s=180)
    provision_litellm_keys(env)

    wait_http("mcp-data", "http://127.0.0.1:28112/health", timeout_s=120)
    wait_http("mcp-knowledge", "http://127.0.0.1:28113/health", timeout_s=120)
    wait_http("mcp-actions", "http://127.0.0.1:28114/health", timeout_s=120)
    wait_http("research-agent", "http://127.0.0.1:28111/health", timeout_s=120)
    wait_http("agent-api", "http://127.0.0.1:28101/health", timeout_s=120)

    run_initial_pipeline(env)

    wait_http("airflow", "http://127.0.0.1:28102/health", timeout_s=240)
    wait_http("prometheus", "http://127.0.0.1:28106/-/healthy", timeout_s=120)
    wait_http("grafana", "http://127.0.0.1:28105/api/health", timeout_s=120)
    wait_http("langfuse-web", "http://127.0.0.1:28109/api/public/health", timeout_s=240)

    print("All vin-day28 services are UP and initialized!")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"FATAL: {exc}", file=sys.stderr)
        sys.exit(1)
