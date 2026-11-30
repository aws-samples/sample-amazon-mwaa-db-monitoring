"""
Baseline ETL DAG used to generate a healthy load pattern on the MWAA metadata
database. Run on a schedule to establish baselines and contrast with the
pressure scenarios.

Fictitious workload — no real data is processed.
"""
from __future__ import annotations

import random
import time
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

DEFAULT_ARGS = {
    "owner": "mwaa-monitoring-demo",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=1),
}


def _extract(**context):
    """Pretend to extract records from a source system."""
    time.sleep(random.uniform(1, 3))
    records = [{"id": i, "value": random.random()} for i in range(100)]
    context["ti"].xcom_push(key="record_count", value=len(records))
    return len(records)


def _transform(**context):
    count = context["ti"].xcom_pull(task_ids="extract", key="record_count")
    time.sleep(random.uniform(1, 2))
    return {"rows_transformed": count, "status": "ok"}


def _validate(**_):
    time.sleep(random.uniform(0.5, 1.5))
    return "valid"


def _load(**_):
    time.sleep(random.uniform(1, 2))
    return "loaded"


def _notify(**context):
    ts = context["ts"]
    print(f"[mwaa_baseline_etl] run complete at {ts}")


with DAG(
    dag_id="mwaa_baseline_etl",
    description="Healthy baseline workload for MWAA DB dashboard demo.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule_interval="*/15 * * * *",
    catchup=False,
    max_active_runs=2,
    tags=["simulation", "baseline"],
) as dag:

    extract = PythonOperator(task_id="extract", python_callable=_extract)
    transform = PythonOperator(task_id="transform", python_callable=_transform)
    validate = PythonOperator(task_id="validate", python_callable=_validate)
    load = PythonOperator(task_id="load", python_callable=_load)
    notify = PythonOperator(task_id="notify", python_callable=_notify)

    extract >> transform >> validate >> load >> notify
