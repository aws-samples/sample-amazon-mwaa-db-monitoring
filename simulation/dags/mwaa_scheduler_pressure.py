"""
Scheduler pressure DAG. Uses dynamic task mapping to create many small tasks
that force the scheduler loop to work harder — useful for observing scheduler
heartbeat dips and elevated write latency on the metadata database.
"""
from __future__ import annotations

import random
from datetime import datetime, timedelta

from airflow import DAG
from airflow.decorators import task

DEFAULT_ARGS = {
    "owner": "mwaa-monitoring-demo",
    "depends_on_past": False,
    "retries": 0,
    "retry_delay": timedelta(minutes=1),
}


with DAG(
    dag_id="mwaa_scheduler_pressure",
    description="Dynamic task fan-out to stress the Airflow scheduler loop.",
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["simulation", "load_test", "scheduler_pressure"],
) as dag:

    @task
    def generate_ids(count: int = 500) -> list[int]:
        return list(range(count))

    @task
    def process_one(value: int) -> int:
        # Tiny amount of work so the scheduling overhead dominates.
        return value * random.randint(1, 3)

    @task
    def reduce_results(results: list[int]) -> int:
        total = sum(results)
        print(f"[mwaa_scheduler_pressure] total={total} n={len(results)}")
        return total

    ids = generate_ids()
    processed = process_one.expand(value=ids)
    reduce_results(processed)
