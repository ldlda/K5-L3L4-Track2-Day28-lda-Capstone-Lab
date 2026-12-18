"""Vin Day28 Lakehouse & Documents Pipeline Service (FastAPI).

Implements idempotent Bronze -> Silver -> Contract -> Gold -> Publish
and Docs Bronze -> Silver -> Contract -> Embed -> Qdrant steps.
"""
from __future__ import annotations

import hashlib
import hmac
import json
import os
import re
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boto3
import duckdb
import httpx
import psycopg
import pyarrow as pa
import yaml
from confluent_kafka import Consumer, TopicPartition
from deltalake import DeltaTable, write_deltalake
from fastapi import Depends, FastAPI, Header, HTTPException
from fastapi.responses import PlainTextResponse
from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, generate_latest
from pydantic import BaseModel
from qdrant_client import QdrantClient
from qdrant_client.http import models as qmodels

# --- Configuration ---
PIPELINE_TOKEN = os.environ["PIPELINE_TOKEN"]
KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
MINIO_ENDPOINT = os.environ.get("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.environ.get("MINIO_ROOT_USER", "minioadmin")
MINIO_SECRET_KEY = os.environ["MINIO_ROOT_PASSWORD"]
LAKE_BUCKET = os.environ.get("LAKE_BUCKET", "lake")
PG_INGEST_DSN = os.environ["PG_INGEST_DSN"]
LITELLM_URL = os.environ.get("LITELLM_URL", "http://litellm:4000")
LITELLM_API_KEY = os.environ.get("LITELLM_API_KEY", os.environ.get("LITELLM_MASTER_KEY", ""))
QDRANT_URL = os.environ.get("QDRANT_URL", "http://qdrant:6333")
QDRANT_API_KEY = os.environ["QDRANT_API_KEY"]
DOCS_JSON_PATH = Path(os.environ.get("DOCS_JSON_PATH", "/app/data/documents.json"))
CONTRACT_PATH = Path(os.environ.get("CONTRACT_PATH", "/app/contracts/silver_contract.yaml"))

CDC_TOPICS = {
    "vin.crm.accounts": ("accounts", re.compile(r"^C-[0-9]+$")),
    "vin.erp.orders": ("orders", re.compile(r"^O-[0-9]+$")),
    "vin.erp.credit_requests": ("credit_requests", re.compile(r"^R-[0-9]+$")),
}

STORAGE_OPTIONS = {
    "AWS_ENDPOINT_URL": MINIO_ENDPOINT,
    "AWS_ACCESS_KEY_ID": MINIO_ACCESS_KEY,
    "AWS_SECRET_ACCESS_KEY": MINIO_SECRET_KEY,
    "AWS_REGION": "us-east-1",
    "AWS_ALLOW_HTTP": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}

# --- Metrics ---
STEPS_TOTAL = Counter("day28_pipeline_steps_total", "Pipeline step executions", ["step", "outcome"])
GOLD_VERSION = Gauge("day28_pipeline_gold_version", "Latest published Gold Delta version")
PUBLISHED_SECONDS = Gauge("day28_pipeline_published_seconds", "Unix timestamp of last Gold publish")
CDC_DELAY_SECONDS = Gauge("day28_pipeline_cdc_delay_seconds", "CDC end-to-end delay in seconds")

app = FastAPI(title="vin-day28-pipeline")


def _s3_client():
    return boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
        region_name="us-east-1",
    )


def _delta_uri(rel_path: str) -> str:
    return f"s3://{LAKE_BUCKET}/{rel_path.lstrip('/')}"


def _read_delta_arrow(rel_path: str) -> tuple[pa.Table | None, int]:
    uri = _delta_uri(rel_path)
    try:
        dt = DeltaTable(uri, storage_options=STORAGE_OPTIONS)
        return dt.to_pyarrow_table(), dt.version()
    except Exception:
        return None, -1


def _write_delta(rel_path: str, table: pa.Table, mode: str = "overwrite") -> int:
    uri = _delta_uri(rel_path)
    write_deltalake(
        uri,
        table,
        mode=mode,
        schema_mode="overwrite" if mode == "overwrite" else "merge",
        storage_options=STORAGE_OPTIONS,
    )
    dt = DeltaTable(uri, storage_options=STORAGE_OPTIONS)
    return dt.version()


def _put_json(key: str, payload: dict | list) -> None:
    s3 = _s3_client()
    s3.put_object(
        Bucket=LAKE_BUCKET,
        Key=key.lstrip("/"),
        Body=json.dumps(payload, ensure_ascii=False, indent=2).encode("utf-8"),
        ContentType="application/json",
    )


def _get_json(key: str) -> dict | None:
    s3 = _s3_client()
    try:
        obj = s3.get_object(Bucket=LAKE_BUCKET, Key=key.lstrip("/"))
        return json.loads(obj["Body"].read().decode("utf-8"))
    except Exception:
        return None


def _emit_lineage(
    step: str,
    event_type: str,
    run_uuid: str,
    airflow_run_id: str,
    inputs: list[str] | None = None,
    outputs: list[tuple[str, int | None]] | None = None,
    error: str | None = None,
) -> None:
    now = datetime.now(timezone.utc)
    day = now.strftime("%Y%m%d")
    ts = now.strftime("%Y%m%dT%H%M%S%fZ")
    out_list = []
    for name, rc in (outputs or []):
        facets: dict[str, Any] = {}
        if rc is not None:
            facets["outputStatistics"] = {
                "_producer": "vin-day28-pipeline",
                "_schemaURL": "https://openlineage.io/spec/facets/1-0-0/OutputStatisticsOutputDatasetFacet.json",
                "rowCount": int(rc),
            }
        out_list.append({"namespace": f"s3://{LAKE_BUCKET}", "name": name, "facets": facets})

    event = {
        "eventType": event_type,
        "eventTime": now.isoformat(),
        "producer": "vin-day28-pipeline",
        "schemaURL": "https://openlineage.io/spec/1-0-5/OpenLineage.json",
        "job": {"namespace": "vin-day28", "name": f"pipeline.{step}"},
        "run": {
            "runId": run_uuid,
            "facets": {
                "airflow": {"airflow_run_id": airflow_run_id},
                **({"errorMessage": {"message": error}} if error else {}),
            },
        },
        "inputs": [{"namespace": f"s3://{LAKE_BUCKET}", "name": n} for n in (inputs or [])],
        "outputs": out_list,
    }
    key = f"lineage/{day}/{ts}_{step}_{event_type.lower()}_{run_uuid[:8]}.json"
    try:
        _put_json(key, event)
    except Exception:
        pass


def verify_token(authorization: str | None = Header(default=None)) -> None:
    if not authorization or not authorization.startswith("Bearer "):
        raise HTTPException(status_code=401, detail="Missing bearer token")
    token = authorization[7:].strip()
    if not hmac.compare_digest(token, PIPELINE_TOKEN):
        raise HTTPException(status_code=403, detail="Invalid pipeline token")


class StepRequest(BaseModel):
    airflow_run_id: str = "manual"


@app.on_event("startup")
def restore_metrics_from_manifest() -> None:
    manifest = _get_json("manifests/latest.json")
    if manifest:
        if "gold_version" in manifest:
            GOLD_VERSION.set(float(manifest["gold_version"]))
        if "published_epoch" in manifest:
            PUBLISHED_SECONDS.set(float(manifest["published_epoch"]))
        if "cdc_delay_seconds" in manifest:
            CDC_DELAY_SECONDS.set(float(manifest["cdc_delay_seconds"]))


@app.get("/health")
def health() -> dict:
    return {"status": "ok"}


@app.get("/metrics")
def metrics() -> PlainTextResponse:
    return PlainTextResponse(generate_latest().decode("utf-8"), media_type=CONTENT_TYPE_LATEST)


# --- CDC -> Bronze ---
@app.post("/steps/bronze", dependencies=[Depends(verify_token)])
def step_bronze(req: StepRequest) -> dict:
    run_uuid = str(uuid.uuid4())
    _emit_lineage("bronze", "START", run_uuid, req.airflow_run_id, inputs=list(CDC_TOPICS.keys()))
    try:
        existing_tbl, _ = _read_delta_arrow("bronze/cdc")
        max_offsets: dict[str, int] = {t: -1 for t in CDC_TOPICS}
        if existing_tbl is not None and existing_tbl.num_rows > 0:
            con = duckdb.connect()
            con.register("bronze_cdc", existing_tbl)
            for topic, max_off in con.execute(
                "SELECT topic, MAX(offset_id) FROM bronze_cdc GROUP BY topic"
            ).fetchall():
                if topic in max_offsets and max_off is not None:
                    max_offsets[topic] = int(max_off)

        consumer = Consumer({
            "bootstrap.servers": KAFKA_BOOTSTRAP,
            "group.id": f"vin-pipeline-bronze-{uuid.uuid4().hex[:8]}",
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
        })

        batch: list[dict] = []
        quarantined: list[dict] = []
        try:
            for topic, (_, id_re) in CDC_TOPICS.items():
                tp = TopicPartition(topic, 0)
                try:
                    low, high = consumer.get_watermark_offsets(tp, timeout=5.0)
                except Exception:
                    continue
                start_off = max(low, max_offsets[topic] + 1)
                if start_off >= high:
                    continue
                consumer.assign([TopicPartition(topic, 0, start_off)])
                empty_polls = 0
                deadline = time.time() + 15.0
                while time.time() < deadline and len(batch) < 50000:
                    msg = consumer.poll(0.5)
                    if msg is None:
                        empty_polls += 1
                        if empty_polls >= 2:
                            break
                        continue
                    if msg.error():
                        break
                    empty_polls = 0
                    off = msg.offset()
                    if off >= high:
                        break
                    raw_val = msg.value()
                    raw_key = msg.key()
                    key_id = ""
                    if raw_key:
                        try:
                            kobj = json.loads(raw_key.decode("utf-8"))
                            key_id = str(kobj.get("id", "")) if isinstance(kobj, dict) else str(kobj)
                        except Exception:
                            key_id = ""

                    # Debezium tombstone after delete: skip cleanly
                    if raw_val is None:
                        continue

                    try:
                        val = json.loads(raw_val.decode("utf-8"))
                    except Exception:
                        quarantined.append({"topic": topic, "offset": off, "reason": "invalid_json"})
                        continue

                    op = val.get("op")
                    after = val.get("after")
                    before = val.get("before")
                    if not key_id:
                        if isinstance(after, dict) and after.get("id"):
                            key_id = str(after["id"])
                        elif isinstance(before, dict) and before.get("id"):
                            key_id = str(before["id"])

                    if op not in ("c", "u", "d", "r") or not key_id or not id_re.match(key_id):
                        quarantined.append({
                            "topic": topic,
                            "offset": off,
                            "key_id": key_id,
                            "op": op,
                            "reason": "invalid_envelope",
                        })
                        continue

                    source_ms = int(val.get("ts_ms") or (val.get("source") or {}).get("ts_ms") or int(time.time() * 1000))
                    after_json = json.dumps(after, ensure_ascii=False) if after is not None else ""
                    batch.append({
                        "topic": topic,
                        "offset_id": int(off),
                        "key_id": key_id,
                        "op": str(op),
                        "after_json": after_json,
                        "source_ms": source_ms,
                    })
                    if off + 1 >= high:
                        break
        finally:
            consumer.close()

        if quarantined:
            ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
            _put_json(f"contracts/quarantine/bronze_{ts}_{req.airflow_run_id}.json", quarantined)
            STEPS_TOTAL.labels(step="bronze_envelope", outcome="failed").inc(len(quarantined))

        if not batch:
            STEPS_TOTAL.labels(step="bronze", outcome="ok").inc()
            _emit_lineage("bronze", "COMPLETE", run_uuid, req.airflow_run_id, outputs=[("bronze/cdc", 0)])
            return {"changed": False, "rows": 0, "quarantined": len(quarantined)}

        schema = pa.schema([
            ("topic", pa.string()),
            ("offset_id", pa.int64()),
            ("key_id", pa.string()),
            ("op", pa.string()),
            ("after_json", pa.string()),
            ("source_ms", pa.int64()),
        ])
        pa_tbl = pa.Table.from_pylist(batch, schema=schema)
        version = _write_delta("bronze/cdc", pa_tbl, mode="append")
        STEPS_TOTAL.labels(step="bronze", outcome="ok").inc()
        _emit_lineage("bronze", "COMPLETE", run_uuid, req.airflow_run_id, outputs=[("bronze/cdc", len(batch))])
        return {"changed": True, "rows": len(batch), "quarantined": len(quarantined), "bronze_version": version}
    except Exception as exc:
        STEPS_TOTAL.labels(step="bronze", outcome="error").inc()
        _emit_lineage("bronze", "FAIL", run_uuid, req.airflow_run_id, error=str(exc))
        raise HTTPException(status_code=500, detail=str(exc))


def _norm_ts(val: Any) -> str:
    if val is None:
        return datetime.now(timezone.utc).isoformat()
    if isinstance(val, (int, float)):
        # Debezium microseconds or milliseconds
        if val > 1e14:
            return datetime.fromtimestamp(val / 1_000_000, tz=timezone.utc).isoformat()
        if val > 1e11:
            return datetime.fromtimestamp(val / 1_000, tz=timezone.utc).isoformat()
        return datetime.fromtimestamp(val, tz=timezone.utc).isoformat()
    return str(val)


# --- Bronze -> Silver ---
@app.post("/steps/silver", dependencies=[Depends(verify_token)])
def step_silver(req: StepRequest) -> dict:
    run_uuid = str(uuid.uuid4())
    _emit_lineage("silver", "START", run_uuid, req.airflow_run_id, inputs=["bronze/cdc"])
    try:
        bronze_tbl, _ = _read_delta_arrow("bronze/cdc")
        if bronze_tbl is None or bronze_tbl.num_rows == 0:
            raise RuntimeError("bronze/cdc is empty")

        con = duckdb.connect()
        con.register("bronze_cdc", bronze_tbl)

        counts: dict[str, int] = {}
        outputs: list[tuple[str, int]] = []

        for topic, (tbl_name, _) in CDC_TOPICS.items():
            rows = con.execute(
                """
                WITH ranked AS (
                    SELECT key_id, op, after_json, source_ms,
                           ROW_NUMBER() OVER (PARTITION BY key_id ORDER BY offset_id DESC) AS rn
                    FROM bronze_cdc
                    WHERE topic = ?
                )
                SELECT key_id, op, after_json, source_ms
                FROM ranked
                WHERE rn = 1 AND op != 'd' AND after_json IS NOT NULL AND after_json != ''
                """,
                [topic],
            ).fetchall()

            parsed: list[dict] = []
            for key_id, _op, after_json, source_ms in rows:
                rec = json.loads(after_json)
                if tbl_name == "accounts":
                    parsed.append({
                        "id": str(rec.get("id", key_id)),
                        "display_name": str(rec.get("display_name", "")),
                        "region": str(rec.get("region", "")),
                        "segment": str(rec.get("segment", "")),
                        "status": str(rec.get("status", "")),
                        "credit_vnd": int(rec.get("credit_vnd", 0)),
                        "updated_at": _norm_ts(rec.get("updated_at")),
                        "source_ms": int(source_ms),
                    })
                elif tbl_name == "orders":
                    parsed.append({
                        "id": str(rec.get("id", key_id)),
                        "account_id": str(rec.get("account_id", "")),
                        "amount_vnd": int(rec.get("amount_vnd", 0)),
                        "status": str(rec.get("status", "")),
                        "updated_at": _norm_ts(rec.get("updated_at")),
                        "source_ms": int(source_ms),
                    })
                elif tbl_name == "credit_requests":
                    parsed.append({
                        "id": str(rec.get("id", key_id)),
                        "account_id": str(rec.get("account_id", "")),
                        "requested_vnd": int(rec.get("requested_vnd", 0)),
                        "reason": str(rec.get("reason", "")),
                        "status": str(rec.get("status", "")),
                        "idempotency_key": str(rec.get("idempotency_key", "")),
                        "updated_at": _norm_ts(rec.get("updated_at")),
                        "source_ms": int(source_ms),
                    })

            if tbl_name == "accounts":
                schema = pa.schema([
                    ("id", pa.string()), ("display_name", pa.string()), ("region", pa.string()),
                    ("segment", pa.string()), ("status", pa.string()), ("credit_vnd", pa.int64()),
                    ("updated_at", pa.string()), ("source_ms", pa.int64()),
                ])
            elif tbl_name == "orders":
                schema = pa.schema([
                    ("id", pa.string()), ("account_id", pa.string()), ("amount_vnd", pa.int64()),
                    ("status", pa.string()), ("updated_at", pa.string()), ("source_ms", pa.int64()),
                ])
            else:
                schema = pa.schema([
                    ("id", pa.string()), ("account_id", pa.string()), ("requested_vnd", pa.int64()),
                    ("reason", pa.string()), ("status", pa.string()), ("idempotency_key", pa.string()),
                    ("updated_at", pa.string()), ("source_ms", pa.int64()),
                ])

            pa_tbl = pa.Table.from_pylist(parsed, schema=schema)
            _write_delta(f"silver/{tbl_name}", pa_tbl, mode="overwrite")
            counts[tbl_name] = len(parsed)
            outputs.append((f"silver/{tbl_name}", len(parsed)))

        STEPS_TOTAL.labels(step="silver", outcome="ok").inc()
        _emit_lineage("silver", "COMPLETE", run_uuid, req.airflow_run_id, inputs=["bronze/cdc"], outputs=outputs)
        return {"changed": True, "counts": counts}
    except Exception as exc:
        STEPS_TOTAL.labels(step="silver", outcome="error").inc()
        _emit_lineage("silver", "FAIL", run_uuid, req.airflow_run_id, error=str(exc))
        raise HTTPException(status_code=500, detail=str(exc))


# --- Contract Check ---
@app.post("/steps/contract", dependencies=[Depends(verify_token)])
def step_contract(req: StepRequest) -> dict:
    run_uuid = str(uuid.uuid4())
    _emit_lineage(
        "contract", "START", run_uuid, req.airflow_run_id,
        inputs=["silver/accounts", "silver/orders", "silver/credit_requests"],
    )
    try:
        contract = yaml.safe_load(CONTRACT_PATH.read_text(encoding="utf-8"))
        con = duckdb.connect()
        for tbl_name in ("accounts", "orders", "credit_requests"):
            t, _ = _read_delta_arrow(f"silver/{tbl_name}")
            if t is None:
                raise RuntimeError(f"silver/{tbl_name} missing")
            con.register(tbl_name, t)

        results = []
        failed = []
        for ds_name, ds_cfg in contract.get("datasets", {}).items():
            for chk in ds_cfg.get("checks", []):
                violations = int(con.execute(chk["sql"]).fetchone()[0])
                entry = {
                    "dataset": ds_name,
                    "check": chk["name"],
                    "description": chk.get("description", ""),
                    "violations": violations,
                    "passed": violations == 0,
                }
                results.append(entry)
                if violations > 0:
                    failed.append(entry)

        ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        report = {
            "airflow_run_id": req.airflow_run_id,
            "checked_at": datetime.now(timezone.utc).isoformat(),
            "total_checks": len(results),
            "failed_count": len(failed),
            "passed": len(failed) == 0,
            "results": results,
        }
        _put_json(f"contracts/report_{ts}_{run_uuid[:8]}.json", report)

        if failed:
            # Capture offending rows for quarantine visibility
            quarantine_payload = {
                "airflow_run_id": req.airflow_run_id,
                "quarantined_at": datetime.now(timezone.utc).isoformat(),
                "failed_checks": failed,
                "cap_violating_accounts": [
                    dict(zip(["id", "display_name", "segment", "credit_vnd"], row))
                    for row in con.execute(
                        """
                        SELECT id, display_name, segment, credit_vnd FROM accounts
                        WHERE (segment = 'sme' AND credit_vnd > 400000000)
                           OR (segment = 'mid' AND credit_vnd > 2000000000)
                           OR (segment = 'enterprise' AND credit_vnd > 10000000000)
                        LIMIT 50
                        """
                    ).fetchall()
                ],
            }
            _put_json(f"contracts/quarantine/silver_{ts}_{run_uuid[:8]}.json", quarantine_payload)
            STEPS_TOTAL.labels(step="contract", outcome="failed").inc()
            _emit_lineage("contract", "FAIL", run_uuid, req.airflow_run_id, error=f"{len(failed)} checks failed")
            raise HTTPException(
                status_code=422,
                detail={"message": "Silver data contract failed", "failed": failed},
            )

        STEPS_TOTAL.labels(step="contract", outcome="ok").inc()
        _emit_lineage("contract", "COMPLETE", run_uuid, req.airflow_run_id, outputs=[("contracts/report", len(results))])
        return {"ok": True, "changed": True, "checks": len(results)}
    except HTTPException:
        raise
    except Exception as exc:
        STEPS_TOTAL.labels(step="contract", outcome="error").inc()
        _emit_lineage("contract", "FAIL", run_uuid, req.airflow_run_id, error=str(exc))
        raise HTTPException(status_code=500, detail=str(exc))


# --- Silver -> Gold ---
@app.post("/steps/gold", dependencies=[Depends(verify_token)])
def step_gold(req: StepRequest) -> dict:
    run_uuid = str(uuid.uuid4())
    _emit_lineage(
        "gold", "START", run_uuid, req.airflow_run_id,
        inputs=["silver/accounts", "silver/orders", "silver/credit_requests"],
    )
    try:
        con = duckdb.connect()
        for tbl_name in ("accounts", "orders", "credit_requests"):
            t, _ = _read_delta_arrow(f"silver/{tbl_name}")
            if t is None:
                raise RuntimeError(f"silver/{tbl_name} missing")
            con.register(tbl_name, t)

        facts_arrow = con.execute(
            """
            WITH ord AS (
                SELECT account_id,
                       COUNT(*) FILTER (WHERE status IN ('confirmed', 'paid')) AS confirmed_orders,
                       COALESCE(SUM(amount_vnd) FILTER (WHERE status IN ('confirmed', 'paid')), 0) AS confirmed_total_vnd
                FROM orders
                GROUP BY account_id
            ),
            req AS (
                SELECT account_id,
                       COUNT(*) FILTER (WHERE status = 'submitted') AS open_credit_requests
                FROM credit_requests
                GROUP BY account_id
            )
            SELECT
                a.id AS account_id,
                a.display_name,
                a.region,
                a.segment,
                a.status,
                CAST(a.credit_vnd AS BIGINT) AS credit_vnd,
                CAST(COALESCE(o.confirmed_orders, 0) AS INTEGER) AS confirmed_orders,
                CAST(COALESCE(o.confirmed_total_vnd, 0) AS BIGINT) AS confirmed_total_vnd,
                CAST(COALESCE(r.open_credit_requests, 0) AS INTEGER) AS open_credit_requests,
                CAST(a.source_ms AS BIGINT) AS source_ms
            FROM accounts a
            LEFT JOIN ord o ON a.id = o.account_id
            LEFT JOIN req r ON a.id = r.account_id
            ORDER BY a.id
            """
        ).fetch_arrow_table()

        con.register("account_facts", facts_arrow)
        region_arrow = con.execute(
            """
            SELECT
                region,
                CAST(COUNT(*) AS INTEGER) AS account_count,
                CAST(SUM(credit_vnd) AS BIGINT) AS total_credit_vnd,
                CAST(SUM(confirmed_orders) AS INTEGER) AS confirmed_orders,
                CAST(SUM(confirmed_total_vnd) AS BIGINT) AS confirmed_total_vnd,
                CAST(SUM(open_credit_requests) AS INTEGER) AS open_credit_requests
            FROM account_facts
            GROUP BY region
            ORDER BY region
            """
        ).fetch_arrow_table()

        v_facts = _write_delta("gold/account_facts", facts_arrow, mode="overwrite")
        v_region = _write_delta("gold/region_summary", region_arrow, mode="overwrite")

        STEPS_TOTAL.labels(step="gold", outcome="ok").inc()
        _emit_lineage(
            "gold", "COMPLETE", run_uuid, req.airflow_run_id,
            inputs=["silver/accounts", "silver/orders", "silver/credit_requests"],
            outputs=[
                ("gold/account_facts", facts_arrow.num_rows),
                ("gold/region_summary", region_arrow.num_rows),
            ],
        )
        return {
            "changed": True,
            "gold_version": v_facts,
            "region_version": v_region,
            "account_facts_rows": facts_arrow.num_rows,
            "region_summary_rows": region_arrow.num_rows,
        }
    except Exception as exc:
        STEPS_TOTAL.labels(step="gold", outcome="error").inc()
        _emit_lineage("gold", "FAIL", run_uuid, req.airflow_run_id, error=str(exc))
        raise HTTPException(status_code=500, detail=str(exc))


# --- Publish Gold -> Postgres serving + manifest ---
@app.post("/steps/publish", dependencies=[Depends(verify_token)])
def step_publish(req: StepRequest) -> dict:
    run_uuid = str(uuid.uuid4())
    _emit_lineage("publish", "START", run_uuid, req.airflow_run_id, inputs=["gold/account_facts"])
    try:
        facts_tbl, gold_ver = _read_delta_arrow("gold/account_facts")
        if facts_tbl is None or gold_ver < 0:
            raise RuntimeError("gold/account_facts missing")

        rows = facts_tbl.to_pylist()
        now = datetime.now(timezone.utc)
        now_iso = now.isoformat()
        now_epoch = now.timestamp()

        max_source_ms = max((int(r.get("source_ms") or 0) for r in rows), default=0)
        cdc_delay = max(0.0, now_epoch - (max_source_ms / 1000.0)) if max_source_ms > 0 else 0.0

        with psycopg.connect(PG_INGEST_DSN, autocommit=False) as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM serving.account_features")
                cur.executemany(
                    """
                    INSERT INTO serving.account_features (
                        account_id, display_name, region, segment, status,
                        credit_vnd, confirmed_orders, confirmed_total_vnd,
                        open_credit_requests, gold_version, published_at
                    ) VALUES (
                        %(account_id)s, %(display_name)s, %(region)s, %(segment)s, %(status)s,
                        %(credit_vnd)s, %(confirmed_orders)s, %(confirmed_total_vnd)s,
                        %(open_credit_requests)s, %(gold_version)s, %(published_at)s
                    )
                    """,
                    [
                        {
                            "account_id": r["account_id"],
                            "display_name": r["display_name"],
                            "region": r["region"],
                            "segment": r["segment"],
                            "status": r["status"],
                            "credit_vnd": int(r["credit_vnd"]),
                            "confirmed_orders": int(r["confirmed_orders"]),
                            "confirmed_total_vnd": int(r["confirmed_total_vnd"]),
                            "open_credit_requests": int(r["open_credit_requests"]),
                            "gold_version": int(gold_ver),
                            "published_at": now_iso,
                        }
                        for r in rows
                    ],
                )
            conn.commit()

        manifest = {
            "gold_version": int(gold_ver),
            "published_at": now_iso,
            "published_epoch": now_epoch,
            "cdc_delay_seconds": round(cdc_delay, 3),
            "row_count": len(rows),
            "airflow_run_id": req.airflow_run_id,
        }
        _put_json("manifests/latest.json", manifest)

        GOLD_VERSION.set(float(gold_ver))
        PUBLISHED_SECONDS.set(now_epoch)
        CDC_DELAY_SECONDS.set(cdc_delay)
        STEPS_TOTAL.labels(step="publish", outcome="ok").inc()
        _emit_lineage(
            "publish", "COMPLETE", run_uuid, req.airflow_run_id,
            inputs=["gold/account_facts"],
            outputs=[("serving.account_features", len(rows))],
        )
        return {"changed": True, **manifest}
    except Exception as exc:
        STEPS_TOTAL.labels(step="publish", outcome="error").inc()
        _emit_lineage("publish", "FAIL", run_uuid, req.airflow_run_id, error=str(exc))
        raise HTTPException(status_code=500, detail=str(exc))


# --- Documents Pipeline ---
@app.post("/steps/docs_bronze", dependencies=[Depends(verify_token)])
def step_docs_bronze(req: StepRequest) -> dict:
    run_uuid = str(uuid.uuid4())
    _emit_lineage("docs_bronze", "START", run_uuid, req.airflow_run_id, inputs=[str(DOCS_JSON_PATH)])
    try:
        if not DOCS_JSON_PATH.exists():
            raise RuntimeError(f"Documents file not found: {DOCS_JSON_PATH}")
        raw_bytes = DOCS_JSON_PATH.read_bytes()
        revision = hashlib.sha256(raw_bytes).hexdigest()
        docs = json.loads(raw_bytes.decode("utf-8"))

        existing_tbl, _ = _read_delta_arrow("bronze/documents")
        if existing_tbl is not None and existing_tbl.num_rows > 0:
            revs = set(existing_tbl.column("revision").to_pylist())
            if revision in revs:
                STEPS_TOTAL.labels(step="docs_bronze", outcome="ok").inc()
                _emit_lineage("docs_bronze", "COMPLETE", run_uuid, req.airflow_run_id, outputs=[("bronze/documents", 0)])
                return {"changed": False, "revision": revision, "rows": 0}

        now_ms = int(time.time() * 1000)
        records = [
            {
                "id": str(d.get("id", "")),
                "title": str(d.get("title", "")),
                "category": str(d.get("category", "")),
                "min_role": str(d.get("min_role", "")),
                "content": str(d.get("content", "")),
                "revision": revision,
                "ingested_ms": now_ms,
            }
            for d in docs
        ]
        schema = pa.schema([
            ("id", pa.string()), ("title", pa.string()), ("category", pa.string()),
            ("min_role", pa.string()), ("content", pa.string()),
            ("revision", pa.string()), ("ingested_ms", pa.int64()),
        ])
        _write_delta("bronze/documents", pa.Table.from_pylist(records, schema=schema), mode="append")
        STEPS_TOTAL.labels(step="docs_bronze", outcome="ok").inc()
        _emit_lineage("docs_bronze", "COMPLETE", run_uuid, req.airflow_run_id, outputs=[("bronze/documents", len(records))])
        return {"changed": True, "revision": revision, "rows": len(records)}
    except Exception as exc:
        STEPS_TOTAL.labels(step="docs_bronze", outcome="error").inc()
        _emit_lineage("docs_bronze", "FAIL", run_uuid, req.airflow_run_id, error=str(exc))
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/steps/docs_silver", dependencies=[Depends(verify_token)])
def step_docs_silver(req: StepRequest) -> dict:
    run_uuid = str(uuid.uuid4())
    _emit_lineage("docs_silver", "START", run_uuid, req.airflow_run_id, inputs=["bronze/documents"])
    try:
        bronze_tbl, _ = _read_delta_arrow("bronze/documents")
        if bronze_tbl is None or bronze_tbl.num_rows == 0:
            raise RuntimeError("bronze/documents is empty")
        con = duckdb.connect()
        con.register("bronze_docs", bronze_tbl)
        latest = con.execute(
            """
            WITH latest_rev AS (
                SELECT revision FROM bronze_docs ORDER BY ingested_ms DESC LIMIT 1
            ),
            dedup AS (
                SELECT b.id, b.title, b.category, b.min_role, b.content, b.revision, b.ingested_ms,
                       ROW_NUMBER() OVER (PARTITION BY b.id ORDER BY b.ingested_ms DESC) AS rn
                FROM bronze_docs b
                JOIN latest_rev r ON b.revision = r.revision
            )
            SELECT id, title, category, min_role, content, revision, ingested_ms
            FROM dedup WHERE rn = 1 ORDER BY id
            """
        ).fetch_arrow_table()
        _write_delta("silver/documents", latest, mode="overwrite")
        STEPS_TOTAL.labels(step="docs_silver", outcome="ok").inc()
        _emit_lineage("docs_silver", "COMPLETE", run_uuid, req.airflow_run_id, outputs=[("silver/documents", latest.num_rows)])
        return {"changed": True, "rows": latest.num_rows}
    except Exception as exc:
        STEPS_TOTAL.labels(step="docs_silver", outcome="error").inc()
        _emit_lineage("docs_silver", "FAIL", run_uuid, req.airflow_run_id, error=str(exc))
        raise HTTPException(status_code=500, detail=str(exc))


@app.post("/steps/docs_contract", dependencies=[Depends(verify_token)])
def step_docs_contract(req: StepRequest) -> dict:
    run_uuid = str(uuid.uuid4())
    _emit_lineage("docs_contract", "START", run_uuid, req.airflow_run_id, inputs=["silver/documents"])
    try:
        contract = yaml.safe_load(CONTRACT_PATH.read_text(encoding="utf-8"))
        docs_tbl, _ = _read_delta_arrow("silver/documents")
        if docs_tbl is None:
            raise RuntimeError("silver/documents missing")
        con = duckdb.connect()
        con.register("documents", docs_tbl)
        failed = []
        checks = contract.get("documents_checks", [])
        for chk in checks:
            v = int(con.execute(chk["sql"]).fetchone()[0])
            if v > 0:
                failed.append({"check": chk["name"], "violations": v})
        if failed:
            STEPS_TOTAL.labels(step="docs_contract", outcome="failed").inc()
            _emit_lineage("docs_contract", "FAIL", run_uuid, req.airflow_run_id, error=str(failed))
            raise HTTPException(status_code=422, detail={"message": "Docs contract failed", "failed": failed})
        STEPS_TOTAL.labels(step="docs_contract", outcome="ok").inc()
        _emit_lineage("docs_contract", "COMPLETE", run_uuid, req.airflow_run_id, outputs=[("contracts/docs", len(checks))])
        return {"ok": True, "changed": True, "checks": len(checks)}
    except HTTPException:
        raise
    except Exception as exc:
        STEPS_TOTAL.labels(step="docs_contract", outcome="error").inc()
        _emit_lineage("docs_contract", "FAIL", run_uuid, req.airflow_run_id, error=str(exc))
        raise HTTPException(status_code=500, detail=str(exc))


def _doc_point_id(doc_id: str) -> int:
    digest = hashlib.sha256(doc_id.encode("utf-8")).digest()
    return int.from_bytes(digest[:8], "big") & ((1 << 63) - 1)


def _embed_batch(texts: list[str]) -> list[list[float]]:
    with httpx.Client(timeout=60.0) as client:
        resp = client.post(
            f"{LITELLM_URL}/v1/embeddings",
            headers={"Authorization": f"Bearer {LITELLM_API_KEY}"},
            json={"model": "embed", "input": texts},
        )
        resp.raise_for_status()
        data = resp.json()["data"]
        data.sort(key=lambda x: x["index"])
        vecs = [d["embedding"] for d in data]
        for v in vecs:
            if len(v) != 384:
                raise RuntimeError(f"Expected 384-dim embedding, got {len(v)}")
        return vecs


@app.post("/steps/docs_embed", dependencies=[Depends(verify_token)])
def step_docs_embed(req: StepRequest) -> dict:
    run_uuid = str(uuid.uuid4())
    _emit_lineage("docs_embed", "START", run_uuid, req.airflow_run_id, inputs=["silver/documents"])
    try:
        docs_tbl, _ = _read_delta_arrow("silver/documents")
        if docs_tbl is None or docs_tbl.num_rows == 0:
            raise RuntimeError("silver/documents is empty")
        docs = docs_tbl.to_pylist()

        qc = QdrantClient(url=QDRANT_URL, api_key=QDRANT_API_KEY, timeout=30.0)
        existing_cols = [c.name for c in qc.get_collections().collections]
        if "docs" not in existing_cols:
            qc.create_collection(
                collection_name="docs",
                vectors_config=qmodels.VectorParams(size=384, distance=qmodels.Distance.COSINE),
            )
            for field in ("doc_id", "category", "min_role"):
                qc.create_payload_index(
                    collection_name="docs",
                    field_name=field,
                    field_schema=qmodels.PayloadSchemaType.KEYWORD,
                )

        points: list[qmodels.PointStruct] = []
        valid_ids: set[int] = set()
        batch_size = 16
        for i in range(0, len(docs), batch_size):
            chunk = docs[i : i + batch_size]
            texts = [f"{d['title']}\n\n{d['content']}" for d in chunk]
            vecs = _embed_batch(texts)
            for d, vec in zip(chunk, vecs):
                pid = _doc_point_id(d["id"])
                valid_ids.add(pid)
                points.append(
                    qmodels.PointStruct(
                        id=pid,
                        vector=vec,
                        payload={
                            "doc_id": d["id"],
                            "id": d["id"],
                            "title": d["title"],
                            "category": d["category"],
                            "min_role": d["min_role"],
                            "content": d["content"],
                        },
                    )
                )

        qc.upsert(collection_name="docs", points=points, wait=True)

        # Delete stale points not in current Silver
        existing_ids: list[int] = []
        offset = None
        while True:
            pts, offset = qc.scroll(collection_name="docs", limit=200, offset=offset, with_payload=False, with_vectors=False)
            for p in pts:
                if isinstance(p.id, int) and p.id not in valid_ids:
                    existing_ids.append(p.id)
            if offset is None:
                break
        if existing_ids:
            qc.delete(collection_name="docs", points_selector=qmodels.PointIdsList(points=existing_ids), wait=True)

        STEPS_TOTAL.labels(step="docs_embed", outcome="ok").inc()
        _emit_lineage("docs_embed", "COMPLETE", run_uuid, req.airflow_run_id, outputs=[("qdrant:docs", len(points))])
        return {"changed": True, "upserted": len(points), "deleted": len(existing_ids)}
    except Exception as exc:
        STEPS_TOTAL.labels(step="docs_embed", outcome="error").inc()
        _emit_lineage("docs_embed", "FAIL", run_uuid, req.airflow_run_id, error=str(exc))
        raise HTTPException(status_code=500, detail=str(exc))


# --- Read Endpoints ---
@app.get("/publication", dependencies=[Depends(verify_token)])
def get_publication() -> dict:
    manifest = _get_json("manifests/latest.json")
    if not manifest:
        raise HTTPException(status_code=404, detail="No Gold publication yet")
    return manifest


@app.get("/facts/{account_id}", dependencies=[Depends(verify_token)])
def get_account_facts(account_id: str) -> dict:
    manifest = _get_json("manifests/latest.json")
    if not manifest:
        raise HTTPException(status_code=404, detail="No Gold publication yet")
    gold_ver = int(manifest["gold_version"])
    with psycopg.connect(PG_INGEST_DSN) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT account_id, display_name, region, segment, status,
                       credit_vnd, confirmed_orders, confirmed_total_vnd,
                       open_credit_requests, gold_version, published_at
                FROM serving.account_features
                WHERE account_id = %s
                """,
                (account_id,),
            )
            row = cur.fetchone()
    if not row:
        raise HTTPException(status_code=404, detail=f"Account {account_id} not found in Gold")
    cols = [
        "account_id", "display_name", "region", "segment", "status",
        "credit_vnd", "confirmed_orders", "confirmed_total_vnd",
        "open_credit_requests", "gold_version", "published_at",
    ]
    data = dict(zip(cols, row))
    data["published_at"] = data["published_at"].isoformat() if hasattr(data["published_at"], "isoformat") else str(data["published_at"])
    data["gold_version"] = gold_ver
    return data


@app.get("/gold/region_summary", dependencies=[Depends(verify_token)])
def get_region_summary() -> dict:
    manifest = _get_json("manifests/latest.json")
    if not manifest:
        raise HTTPException(status_code=404, detail="No Gold publication yet")
    tbl, _ = _read_delta_arrow("gold/region_summary")
    if tbl is None:
        raise HTTPException(status_code=404, detail="gold/region_summary missing")
    return {
        "gold_version": int(manifest["gold_version"]),
        "published_at": manifest.get("published_at"),
        "rows": tbl.to_pylist(),
    }


@app.get("/tables", dependencies=[Depends(verify_token)])
def get_tables() -> dict:
    table_names = [
        "bronze/cdc",
        "bronze/documents",
        "silver/accounts",
        "silver/orders",
        "silver/credit_requests",
        "silver/documents",
        "gold/account_facts",
        "gold/region_summary",
    ]
    out = {}
    for name in table_names:
        tbl, ver = _read_delta_arrow(name)
        out[name] = {"version": ver, "rows": tbl.num_rows if tbl is not None else 0}
    return {"tables": out}


@app.get("/lineage/events", dependencies=[Depends(verify_token)])
def get_lineage_events(limit: int = 20) -> dict:
    limit = max(1, min(limit, 100))
    s3 = _s3_client()
    keys: list[str] = []
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=LAKE_BUCKET, Prefix="lineage/"):
        for obj in page.get("Contents", []):
            keys.append(obj["Key"])
    keys.sort(reverse=True)
    events = []
    for k in keys[:limit]:
        ev = _get_json(k)
        if ev:
            events.append(ev)
    return {"count": len(events), "events": events}
