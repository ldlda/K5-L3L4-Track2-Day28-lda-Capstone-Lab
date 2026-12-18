"""Airflow DAG: Policy Documents JSON -> Bronze -> Silver -> Contract -> Embed -> Qdrant."""
from __future__ import annotations

import os
from datetime import datetime, timedelta

import requests
from airflow import DAG
from airflow.exceptions import AirflowFailException
from airflow.operators.python import PythonOperator, ShortCircuitOperator

PIPELINE_URL = os.environ.get("PIPELINE_URL", "http://pipeline:8000")
PIPELINE_TOKEN = os.environ.get("PIPELINE_TOKEN", "")


def _call_step(step: str, **context) -> dict:
    run_id = context["run_id"]
    resp = requests.post(
        f"{PIPELINE_URL}/steps/{step}",
        json={"airflow_run_id": run_id},
        headers={"Authorization": f"Bearer {PIPELINE_TOKEN}"},
        timeout=180,
    )
    if resp.status_code == 422:
        raise AirflowFailException(f"Docs contract failed (422) at {step}: {resp.text[:500]}")
    resp.raise_for_status()
    return resp.json()


def _docs_bronze_short_circuit(**context) -> bool:
    res = _call_step("docs_bronze", **context)
    return bool(res.get("changed", False))


default_args = {
    "owner": "vin-day28",
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
}

with DAG(
    dag_id="vin_documents_qdrant",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="*/10 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["day28", "documents", "qdrant"],
) as dag:
    t_bronze = ShortCircuitOperator(
        task_id="docs_bronze",
        python_callable=_docs_bronze_short_circuit,
    )
    t_silver = PythonOperator(
        task_id="docs_silver",
        python_callable=_call_step,
        op_kwargs={"step": "docs_silver"},
    )
    t_contract = PythonOperator(
        task_id="docs_contract",
        python_callable=_call_step,
        op_kwargs={"step": "docs_contract"},
        retries=0,
    )
    t_embed = PythonOperator(
        task_id="docs_embed",
        python_callable=_call_step,
        op_kwargs={"step": "docs_embed"},
    )

    t_bronze >> t_silver >> t_contract >> t_embed
