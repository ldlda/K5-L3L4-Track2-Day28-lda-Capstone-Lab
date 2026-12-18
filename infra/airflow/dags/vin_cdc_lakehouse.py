"""Airflow DAG: CDC -> Bronze -> Silver -> Contract -> Gold -> Publish."""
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
        timeout=120,
    )
    if resp.status_code == 422:
        # Contract violation: fail immediately WITHOUT retries!
        raise AirflowFailException(f"Data contract failed (422) at {step}: {resp.text[:500]}")
    resp.raise_for_status()
    return resp.json()


def _bronze_short_circuit(**context) -> bool:
    res = _call_step("bronze", **context)
    return bool(res.get("changed", False))


default_args = {
    "owner": "vin-day28",
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
}

with DAG(
    dag_id="vin_cdc_lakehouse",
    default_args=default_args,
    start_date=datetime(2026, 1, 1),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["day28", "cdc", "lakehouse"],
) as dag:
    t_bronze = ShortCircuitOperator(
        task_id="cdc_to_bronze",
        python_callable=_bronze_short_circuit,
    )
    t_silver = PythonOperator(
        task_id="bronze_to_silver",
        python_callable=_call_step,
        op_kwargs={"step": "silver"},
    )
    t_contract = PythonOperator(
        task_id="contract_check",
        python_callable=_call_step,
        op_kwargs={"step": "contract"},
        retries=0,
    )
    t_gold = PythonOperator(
        task_id="silver_to_gold",
        python_callable=_call_step,
        op_kwargs={"step": "gold"},
    )
    t_publish = PythonOperator(
        task_id="publish",
        python_callable=_call_step,
        op_kwargs={"step": "publish"},
    )

    t_bronze >> t_silver >> t_contract >> t_gold >> t_publish
