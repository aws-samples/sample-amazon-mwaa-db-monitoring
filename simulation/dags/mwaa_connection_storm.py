"""
Connection-storm DAG for the MWAA DB monitoring demo.

Reproduces a metadata database connection storm that exhausts memory, so you
can watch the dashboard and confirm that the monitoring stack's alarms fire:

    connection surge -> database memory exhaustion -> CPU and latency spikes
    -> the database engine may restart

How it works
------------
Amazon MWAA can reach the metadata database through a connection proxy (Amazon
RDS Proxy in our test environment). A proxy shares a few database connections
across many short client sessions, so plain queries barely move the
DatabaseConnections metric. Each storm session therefore sets a session
parameter and creates a temporary table. The proxy can't share a session that
holds state, so it pins the session to its own database connection.

The storm runs in two phases:

1. Connections. FANOUT tasks (default 4) each open connections_per_task pinned
   sessions (default 50), so about 200 database connections are held for
   hold_seconds (default 1,500). This crosses the Critical (> 120) and Warning
   (> 80 for two 5-minute periods) connection thresholds.
2. Memory. After mem_delay_seconds (default 300), every session adds
   mem_step_mb (default 1 MB) to its temporary table every mem_step_seconds
   (default 90), up to temp_buffers_mb (default 24). PostgreSQL keeps
   temporary table pages in each session's temp_buffers, so the memory stays
   allocated. About 200 sessions add about 130 MB per minute, so FreeableMemory
   falls gradually through the 256 MiB Critical threshold instead of the
   database running out of memory between two 1-minute datapoints. The
   database engine may restart once memory runs out, which ends the storm.

Defaults are sized for mw1.small with MaxWorkers=2. The whole run takes about
25 minutes.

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
exhaust the metadata database's memory, which can restart the database engine.

Trigger example:
    airflow dags trigger mwaa_connection_storm --conf '{"force_run": true}'

Tunable conf knobs (all optional except force_run):
    {
      "force_run": true,            # required to run at all
      "connections_per_task": 50,   # pinned DB sessions opened per task
      "hold_seconds": 1500,         # how long to hold the storm (cap 1800)
      "mem_delay_seconds": 300,     # connection-only phase before memory grows
      "mem_step_mb": 1,             # MB each session adds per step
      "mem_step_seconds": 90,       # seconds between steps
      "temp_buffers_mb": 24,        # per-session memory ceiling
      "xcom_payload_kb": 256,       # optional extra write-path pressure
      "ramp_batch_size": 10,        # sessions opened per batch during ramp-up
      "ramp_delay_seconds": 2       # delay between batches
    }
"""
from __future__ import annotations

import os
import threading
import time
from concurrent.futures import ThreadPoolExecutor, wait
from datetime import datetime

from airflow import DAG
from airflow.exceptions import AirflowSkipException
from airflow.operators.python import PythonOperator

# With mw1.small having ~10 task slots, 4 tasks can all run concurrently:
# 4 x 50 = 200 pinned database connections.
FANOUT = int(os.environ.get("MWAA_STORM_FANOUT", "4"))

# Hard ceiling so a runaway conf value can't hold connections indefinitely.
MAX_HOLD_SECONDS = 1800

# Seconds between keepalive queries while a session waits.
KEEPALIVE_SECONDS = 15

# Each padding row is about 1 KB, so 1,000 rows add about 1 MB.
ROWS_PER_MB = 1000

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


class _Stats:
    """Thread-safe counters shared by one task's sessions."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.connected = 0
        self.dropped = 0
        self.filled_mb = 0

    def add_connected(self) -> None:
        with self._lock:
            self.connected += 1

    def add_dropped(self) -> None:
        with self._lock:
            self.dropped += 1

    def record_fill(self, mb: int) -> None:
        with self._lock:
            self.filled_mb = max(self.filled_mb, mb)

    def snapshot(self) -> tuple[int, int, int]:
        with self._lock:
            return self.connected, self.dropped, self.filled_mb


def _hold_one_connection(
    db_url: str,
    conf: dict,
    stop_event: threading.Event,
    ready_barrier: threading.Barrier,
    stats: _Stats,
) -> None:
    """Open one pinned database session, hold it, and grow its memory.

    The session stays open for the whole window, so it counts toward
    DatabaseConnections. After the connection-only phase, it adds rows to a
    temporary table on a fixed schedule. Temporary table pages live in the
    session's temp_buffers, so the memory stays allocated until the session
    ends.

    A Barrier makes all sessions in this task start the hold timer together,
    after every session is open, which maximizes the overlap.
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
        # Autocommit, so the session isn't left idle in an open transaction.
        dbapi_conn = getattr(raw, "dbapi_connection", None) or raw.connection
        dbapi_conn.autocommit = True
        cur = raw.cursor()
        # temp_buffers must be set before the session first uses a temporary
        # table, and both statements must reach the same database connection,
        # so run them in one transaction. Creating the temporary table pins the
        # session to that connection through a connection proxy. set_config()
        # takes a bound parameter so the value can't be interpreted as SQL.
        cur.execute("BEGIN")
        cur.execute(
            "SELECT set_config('temp_buffers', %s, false)",
            (f"{int(conf['temp_buffers_mb'])}MB",),
        )
        cur.execute("CREATE TEMP TABLE storm_pad (pad text)")
        cur.execute("COMMIT")
        stats.add_connected()

        try:
            ready_barrier.wait(timeout=120)
        except threading.BrokenBarrierError:
            pass

        start = time.time()
        deadline = start + conf["hold_seconds"]
        next_step = start + conf["mem_delay_seconds"]
        filled_mb = 0
        rows_per_step = int(conf["mem_step_mb"]) * ROWS_PER_MB
        while not stop_event.is_set():
            now = time.time()
            if now >= deadline:
                break
            if now >= next_step and filled_mb < conf["temp_buffers_mb"]:
                cur.execute(
                    "INSERT INTO storm_pad "
                    "SELECT repeat('x', 1000) FROM generate_series(1, %s)",
                    (rows_per_step,),
                )
                filled_mb += int(conf["mem_step_mb"])
                stats.record_fill(filled_mb)
                next_step += conf["mem_step_seconds"]
            else:
                cur.execute("SELECT 1")
            if filled_mb >= conf["temp_buffers_mb"]:
                pause = KEEPALIVE_SECONDS
            else:
                pause = min(KEEPALIVE_SECONDS, max(1.0, next_step - time.time()))
            stop_event.wait(pause)
    except Exception:
        # The database may close the session when it runs out of memory or
        # restarts. End this session; the storm winds down on its own.
        stats.add_dropped()
        raise
    finally:
        if raw is not None:
            try:
                raw.close()
            except Exception:
                pass
        engine.dispose()


def _storm(task_index: int, **context):
    """Open connections_per_task pinned sessions and hold them under load.

    Opens sessions in batches so the database accepts them gradually, then
    reports progress once a minute until every session ends.
    """
    raw_conf = _conf_from_context(context)
    conf = {
        "connections_per_task": int(raw_conf.get("connections_per_task", 50)),
        "hold_seconds": min(int(raw_conf.get("hold_seconds", 1500)), MAX_HOLD_SECONDS),
        "mem_delay_seconds": int(raw_conf.get("mem_delay_seconds", 300)),
        "mem_step_mb": max(1, int(raw_conf.get("mem_step_mb", 1))),
        "mem_step_seconds": max(10, int(raw_conf.get("mem_step_seconds", 90))),
        "temp_buffers_mb": max(1, int(raw_conf.get("temp_buffers_mb", 24))),
    }
    xcom_payload_kb = int(raw_conf.get("xcom_payload_kb", 256))
    ramp_batch_size = max(1, int(raw_conf.get("ramp_batch_size", 10)))
    ramp_delay_seconds = float(raw_conf.get("ramp_delay_seconds", 2))
    sessions = conf["connections_per_task"]

    db_url = _resolve_metadata_db_url()

    # Optional: exercise the write path via a sizeable XCom row.
    if xcom_payload_kb > 0:
        chunk = ("x" * 1024).encode()
        payload = (chunk * xcom_payload_kb).decode()
        context["ti"].xcom_push(key=f"payload_{task_index}", value=payload)

    print(
        f"[mwaa_connection_storm] task={task_index} opening {sessions} pinned "
        f"sessions (batches of {ramp_batch_size}), hold={conf['hold_seconds']}s, "
        f"memory +{conf['mem_step_mb']}MB every {conf['mem_step_seconds']}s "
        f"after {conf['mem_delay_seconds']}s, up to {conf['temp_buffers_mb']}MB "
        "per session"
    )

    stop_event = threading.Event()
    ready_barrier = threading.Barrier(sessions, timeout=120)
    stats = _Stats()
    futures = []

    with ThreadPoolExecutor(max_workers=sessions) as pool:
        for batch_start in range(0, sessions, ramp_batch_size):
            batch_end = min(batch_start + ramp_batch_size, sessions)
            for _ in range(batch_start, batch_end):
                futures.append(
                    pool.submit(
                        _hold_one_connection,
                        db_url,
                        conf,
                        stop_event,
                        ready_barrier,
                        stats,
                    )
                )
            if batch_end < sessions:
                time.sleep(ramp_delay_seconds)

        pending = set(futures)
        while pending:
            _, pending = wait(pending, timeout=60)
            connected, dropped, filled_mb = stats.snapshot()
            print(
                f"[mwaa_connection_storm] task={task_index} progress: "
                f"open={connected - dropped}/{sessions} dropped={dropped} "
                f"memory_per_session={filled_mb}MB"
            )

    errors = 0
    for fut in futures:
        exc = fut.exception()
        if exc is not None:
            errors += 1
            if errors <= 3:
                print(f"[mwaa_connection_storm] session error: {exc!r}")

    connected, dropped, filled_mb = stats.snapshot()
    print(
        f"[mwaa_connection_storm] task={task_index} done; "
        f"connected={connected}/{sessions} session_errors={errors} "
        f"max_memory_per_session={filled_mb}MB"
    )
    return {"task_index": task_index, "connected": connected, "session_errors": errors}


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
        "Simulates a metadata-DB connection storm that exhausts database "
        "memory. Only runs when triggered with force_run=true. Sized for "
        "mw1.small with MaxWorkers=2."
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
