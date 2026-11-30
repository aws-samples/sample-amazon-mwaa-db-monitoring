"""
Connection-storm / cascade-failure DAG for the MWAA DB monitoring demo.

This DAG reproduces the cascade failure described in the accompanying COE:

    connection spike -> metadata DB memory exhaustion -> swap usage ->
    CPU spike -> engine crash -> 504 errors on the MWAA web server.

Design for mw1.small with MaxWorkers=2
---------------------------------------
The mw1.small environment has limited Celery task slots (~5 per worker, so
~10 total with 2 workers). Previous versions used FANOUT=12 with 25
connections per task, relying on many parallel tasks. In practice only a few
tasks execute simultaneously, so peak connections never reached alarm
thresholds.

This version uses a SMALLER fan-out (4 tasks) but each task opens MANY MORE
connections (75 per task) with a 256 MB work_mem. With 4 tasks running in
parallel, we target 300 connections — well above the 120 Critical threshold.
The connections are opened in batches of 15 with 2s between batches, then
held for a sustained window (5 minutes). Including the ramp-up, connections
stay open for just over 5 minutes, so they usually cover the 2 consecutive
5-minute periods the Warning alarm (> 80) needs. Raise hold_seconds if the
Warning alarm doesn't fire.

Each connection also sets work_mem and runs continuous 2M-row sorts, which
gradually drives FreeableMemory below the 256 MB Critical threshold without
immediately crashing the DB (which would drop all connections and allow
recovery within a single evaluation period).

What triggers (default thresholds in monitoring/mwaa-db-monitoring.yaml):
  * DatabaseConnections > 120 for 1 one-minute period           (Critical)
  * DatabaseConnections > 80 for 2 consecutive 5-minute periods  (Warning)
  * FreeableMemory < 268435456 bytes for 1 one-minute period     (Critical)

Safety guardrails
-----------------
  * schedule_interval=None so it never runs unattended.
  * The worker callable short-circuits unless conf.force_run=true is passed at
    trigger time.
  * hold_seconds is hard-capped so connections always release even if cleanup
    fails.

ONLY run this against a disposable test environment. It is DESIGNED to
intentionally crash the metadata database so you can validate the alarms and
the cascade.

Trigger example:
    airflow dags trigger mwaa_connection_storm --conf '{"force_run": true}'

Tunable conf knobs (all optional):
    {
      "force_run": true,            # required to run at all
      "connections_per_task": 75,   # real DB connections opened per task
      "hold_seconds": 300,          # how long to hold the storm (cap 900)
      "work_mem_mb": 256,           # work_mem per backend -> RAM pressure
      "sort_rows": 2000000,         # rows sorted per query -> CPU + memory
      "xcom_payload_kb": 256,       # optional extra write-path pressure
      "ramp_batch_size": 15,        # connections opened per batch during ramp
      "ramp_delay_seconds": 2       # delay between batches to avoid instant reject
    }
"""
from __future__ import annotations

import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator

# Reduced fan-out: fewer tasks but each much heavier. With mw1.small having
# ~10 task slots, 4 tasks means all can run concurrently, giving us
# 4 x 75 = 300 target connections (well above 120 threshold).
FANOUT = int(os.environ.get("MWAA_STORM_FANOUT", "4"))

# Hard ceiling so a runaway conf value can't hold connections indefinitely.
MAX_HOLD_SECONDS = 900

DEFAULT_ARGS = {
    "owner": "mwaa-monitoring-demo",
    "depends_on_past": False,
    "retries": 0,
}


def _conf_from_context(context) -> dict:
    dag_run = context.get("dag_run")
    return (dag_run.conf or {}) if dag_run else {}


def _require_force_run(**context):
    conf = _conf_from_context(context)
    if not conf.get("force_run"):
        raise AirflowSkipException(
            "mwaa_connection_storm requires conf={'force_run': true} to run. "
            "Skipping to prevent accidental execution."
        )
    return conf


def _resolve_metadata_db_url() -> str:
    """Return the SQLAlchemy URL for the Airflow metadata database.

    Workers already connect to this DB, so the URL is valid from inside a task.
    Tries the modern [database] section first, then legacy [core], then the
    settings constant.
    """
    from airflow.configuration import conf as airflow_conf

    for section, key in (
        ("database", "sql_alchemy_conn"),
        ("core", "sql_alchemy_conn"),
    ):
        try:
            value = airflow_conf.get(section, key)
            if value:
                return value
        except Exception:
            continue

    try:
        from airflow.settings import SQL_ALCHEMY_CONN

        if SQL_ALCHEMY_CONN:
            return SQL_ALCHEMY_CONN
    except Exception:
        pass

    raise RuntimeError("Could not resolve the metadata DB connection string.")


def _hold_one_connection(
    db_url: str,
    hold_seconds: int,
    work_mem_mb: int,
    sort_rows: int,
    stop_event: threading.Event,
    ready_barrier: threading.Barrier,
    worker_id: str,
) -> None:
    """Open a single real backend connection and keep it busy until deadline.

    The connection stays open the entire window (so it counts toward
    DatabaseConnections) and repeatedly runs a work_mem-heavy sort (so the
    backend allocates memory and burns CPU).

    A Barrier is used so all threads in this task wait until every connection
    is established before starting the hold timer. This ensures maximum
    simultaneous connection count for the full duration.
    """
    import sqlalchemy
    from sqlalchemy.pool import NullPool

    engine = sqlalchemy.create_engine(
        db_url,
        poolclass=NullPool,
        connect_args={"connect_timeout": 30},
    )
    raw = None
    try:
        raw = engine.raw_connection()
        cur = raw.cursor()
        # Allocate a large per-backend sort buffer. This is the lever that turns
        # many connections into real RAM pressure on the Aurora instance.
        # Use set_config() with a bound parameter instead of an f-string SET so
        # the value cannot be interpreted as SQL (Semgrep sqlalchemy-execute-raw-query).
        try:
            cur.execute(
                "SELECT set_config('work_mem', %s, false)",
                (f"{int(work_mem_mb)}MB",),
            )
        except Exception:
            pass
        # Never let an individual statement be auto-terminated mid-sort.
        try:
            cur.execute("SET statement_timeout = 0")
        except Exception:
            pass

        # Wait for all sibling connections to be ready before starting the
        # hold window. This maximizes the overlap period.
        try:
            ready_barrier.wait(timeout=60)
        except threading.BrokenBarrierError:
            pass

        deadline = time.time() + hold_seconds
        sort_sql = (
            "SELECT count(*) FROM ("
            "  SELECT md5(g::text) AS h "
            "  FROM generate_series(1, %s) AS g "
            "  ORDER BY md5(g::text)"
            ") s"
        )
        while time.time() < deadline and not stop_event.is_set():
            try:
                cur.execute(sort_sql, (int(sort_rows),))
                cur.fetchall()
            except Exception:
                # Connection may be terminated by OOM or max_connections; keep the
                # thread alive so the barrier doesn't break prematurely for
                # other threads still holding connections.
                time.sleep(5)
                break
        try:
            raw.rollback()
        except Exception:
            pass
    finally:
        if raw is not None:
            try:
                raw.close()
            except Exception:
                pass
        engine.dispose()


def _storm(task_index: int, **context):
    """Open connections_per_task real backends and hold them under load.

    Uses a ramped approach: opens connections in batches to avoid overwhelming
    the DB with simultaneous connect() calls that all get rejected. Once all
    connections are open, a Barrier synchronizes them to start the hold window
    together, maximizing the sustained connection count.
    """
    conf = _conf_from_context(context)

    connections_per_task = int(conf.get("connections_per_task", 75))
    hold_seconds = min(int(conf.get("hold_seconds", 300)), MAX_HOLD_SECONDS)
    work_mem_mb = int(conf.get("work_mem_mb", 256))
    sort_rows = int(conf.get("sort_rows", 2_000_000))
    xcom_payload_kb = int(conf.get("xcom_payload_kb", 256))
    ramp_batch_size = int(conf.get("ramp_batch_size", 15))
    ramp_delay_seconds = float(conf.get("ramp_delay_seconds", 2))

    db_url = _resolve_metadata_db_url()

    # Optional: exercise the write path via a sizeable XCom row.
    if xcom_payload_kb > 0:
        chunk = ("x" * 1024).encode()
        payload = (chunk * xcom_payload_kb).decode()
        context["ti"].xcom_push(key=f"payload_{task_index}", value=payload)

    print(
        f"[mwaa_connection_storm] task={task_index} opening "
        f"{connections_per_task} connections (batches of {ramp_batch_size}), "
        f"hold={hold_seconds}s, work_mem={work_mem_mb}MB, sort_rows={sort_rows}"
    )

    stop_event = threading.Event()
    # Barrier waits for all connection threads before starting the hold timer.
    # Use connections_per_task as the parties count; broken barrier is handled
    # gracefully if some connections fail to establish.
    ready_barrier = threading.Barrier(connections_per_task, timeout=120)

    errors = 0
    futures = []

    # Ramp up connections in batches to avoid mass-rejection from the DB.
    with ThreadPoolExecutor(max_workers=connections_per_task) as pool:
        for batch_start in range(0, connections_per_task, ramp_batch_size):
            batch_end = min(batch_start + ramp_batch_size, connections_per_task)
            for i in range(batch_start, batch_end):
                futures.append(
                    pool.submit(
                        _hold_one_connection,
                        db_url,
                        hold_seconds,
                        work_mem_mb,
                        sort_rows,
                        stop_event,
                        ready_barrier,
                        f"{task_index}-{i}",
                    )
                )
            # Brief pause between batches so the DB accepts connections
            # gradually rather than rejecting a flood.
            if batch_end < connections_per_task:
                time.sleep(ramp_delay_seconds)

        for fut in as_completed(futures):
            exc = fut.exception()
            if exc is not None:
                errors += 1
                print(f"[mwaa_connection_storm] connection error: {exc!r}")

    print(
        f"[mwaa_connection_storm] task={task_index} done; "
        f"connection_errors={errors}/{connections_per_task}"
    )
    return {"task_index": task_index, "connection_errors": errors}


def _summary(**context):
    ti = context["ti"]
    conf = _conf_from_context(context)
    print(
        "[mwaa_connection_storm] completed with "
        f"fanout={FANOUT}, conf={conf}, run_id={ti.run_id}"
    )


with DAG(
    dag_id="mwaa_connection_storm",
    description=(
        "Simulates a metadata-DB connection storm and cascade failure "
        "(connections -> memory -> swap -> CPU -> crash -> 504). Only runs "
        "when triggered with force_run=true. Optimized for mw1.small with "
        "MaxWorkers=2."
    ),
    default_args=DEFAULT_ARGS,
    start_date=datetime(2026, 1, 1),
    schedule_interval=None,
    catchup=False,
    max_active_runs=1,
    tags=["simulation", "load_test", "memory_pressure", "cascade_failure"],
) as dag:

    guard = PythonOperator(
        task_id="guard_require_force_run",
        python_callable=_require_force_run,
    )

    holders = [
        PythonOperator(
            task_id=f"storm_{i:03d}",
            python_callable=_storm,
            op_kwargs={"task_index": i},
        )
        for i in range(FANOUT)
    ]

    summary = PythonOperator(
        task_id="summary",
        python_callable=_summary,
        trigger_rule="all_done",
    )

    guard >> holders >> summary
