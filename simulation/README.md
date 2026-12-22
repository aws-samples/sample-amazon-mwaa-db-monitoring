# simulation/

Airflow DAGs that generate realistic load against the MWAA metadata database, so you
can see the dashboard light up and validate that the alarms fire. These use
**fictitious workloads** — no real data is processed.

## The DAGs

| DAG | What it demonstrates | Expected dashboard impact |
|---|---|---|
| `mwaa_baseline_etl` | A benign ETL running every 15 minutes (5 tasks, light XCom, small sleeps). Run continuously to establish a healthy baseline. | Steady connections (~10-20), flat memory, scheduler heartbeat healthy. |
| `mwaa_connection_storm` | Reproduces a connection storm that exhausts the metadata database's memory. 4 tasks each hold **50 pinned database sessions** (about 200 connections), then grow each session's memory slowly through a temporary table. Sized for `mw1.small` with MaxWorkers=2; a run takes about 25 minutes. | DatabaseConnections jumps past 120 (Critical) and stays there, FreeableMemory falls below 256 MiB (Critical) and stays there for about 15 minutes, write latency rises, and the database engine may restart at the end. |
| `mwaa_scheduler_pressure` | Creates hundreds of tiny dynamic tasks (default 500) to stress the scheduler loop via dynamic task mapping. | Scheduler heartbeat dips, write latency and queue depth rise. |

All DAGs are idempotent, have conservative default concurrency, and use only
in-memory Python — except `mwaa_connection_storm`, which deliberately opens
direct connections to the Airflow metadata database.

## How `mwaa_connection_storm` works

Amazon MWAA can reach the metadata database through a connection proxy (Amazon RDS
Proxy in our test environment). A proxy shares a few database connections across
many client sessions, so plain queries from many clients barely move the
`DatabaseConnections` metric. An earlier version of this DAG ran heavy sorts on
plain connections: on a new `mw1.small` environment it never pushed
`DatabaseConnections` past 57, and the database engine restarted within about two
minutes, before any alarm fired.

The current version works around the proxy and controls the memory pressure:

- **Pinned sessions.** Each session sets `temp_buffers` and creates a temporary
  table. The proxy can't share a session that holds state, so it gives the
  session its own database connection. 4 tasks × 50 sessions hold about 200
  connections.
- **Ramped opening.** Sessions open in batches of 10, 2 seconds apart, and a
  barrier starts every session's hold timer together.
- **Connection-only phase.** For the first 5 minutes, sessions only run a
  keepalive query, so both connection alarms fire first.
- **Slow memory growth.** After that, each session adds about 1 MB to its
  temporary table every 90 seconds, up to 24 MB. PostgreSQL keeps temporary table
  pages in the session's `temp_buffers`, so the memory stays allocated. About 200
  sessions add about 130 MB per minute, so `FreeableMemory` falls gradually
  through 256 MiB instead of the database running out of memory between two
  1-minute datapoints.
- **Hard cap.** Sessions close after `hold_seconds` (default 1,500), hard-capped at
  1,800.

Because the sessions are opened directly (bypassing Airflow's ORM pool), the storm
size is independent of worker autoscaling: `(concurrent tasks) × connections_per_task`.

### Example run

On `mw1.small` with MaxWorkers=2 and Apache Airflow 2.10.3 (December 2026), a run
with the default settings produced:

| Time after trigger | What happened |
|---|---|
| 1-2 minutes | `DatabaseConnections` rose from 36 to 216, and `FreeableMemory` fell from about 1,600 MiB to about 400 MiB |
| 5 minutes | `<env>-DB-Connections-Critical` entered ALARM |
| 8 minutes | `<env>-DB-Connections-Warning` entered ALARM |
| 10 minutes | `FreeableMemory` fell below 256 MiB. It stayed between 38 and 81 MiB until minute 24 |
| 13 minutes | `<env>-DB-FreeableMemory-Critical` entered ALARM. Over the next 10 minutes, write latency rose from under 1 ms to 20-34 ms |
| 17 minutes | The recommended `MWAA-<env>-DatabaseFreeableMemory` alarm (512 MiB) entered ALARM |
| 25 minutes | The database engine restarted, `FreeableMemory` reported 0, and the web server didn't respond for over a minute. All storm tasks still succeeded |
| 29-31 minutes | All alarms returned to OK |

### Target alarm thresholds

These are the default thresholds of the `monitoring/` stack. The storm crosses them
on `mw1.small` without any threshold overrides.

| Alarm | Condition | How the DAG triggers it |
|---|---|---|
| DB-Connections-Critical | DatabaseConnections > 120 for 1× 1-min period | About 200 pinned connections from the first minute |
| DB-Connections-Warning | DatabaseConnections > 80 for 2× 5-min periods | The connections are held for 25 minutes |
| DB-FreeableMemory-Critical | FreeableMemory < 256 MiB for 1× 1-min period | Memory grows about 130 MB per minute after the 5-minute connection-only phase |

The 512 MiB freeable-memory warning comes from the MWAA recommended alarms
(`MWAA-<env>-DatabaseFreeableMemory`, average < 512 MiB for 3× 5-min periods), not
from the `monitoring/` stack.

If `FreeableMemory` doesn't fall below 256 MiB on a larger environment class,
raise `connections_per_task` or `temp_buffers_mb`. If the database engine restarts
before the memory alarm fires, lower `mem_step_mb` or raise `mem_step_seconds`.

### Tunable conf knobs

| key | default | effect |
|---|---|---|
| `force_run` | — | **required**; storm refuses to run without it |
| `connections_per_task` | `50` | pinned database sessions each task opens |
| `hold_seconds` | `1500` | storm duration (hard-capped at 1800) |
| `mem_delay_seconds` | `300` | connection-only phase before memory starts growing |
| `mem_step_mb` | `1` | MB each session adds per step |
| `mem_step_seconds` | `90` | seconds between steps |
| `temp_buffers_mb` | `24` | per-session memory ceiling |
| `xcom_payload_kb` | `256` | optional extra write-path pressure |
| `ramp_batch_size` | `10` | sessions opened per batch during ramp-up |
| `ramp_delay_seconds` | `2` | delay between batches |

## Safety

- DAGs live under the `simulation` and `load_test` tags so you can filter them.
- Default `concurrency` and `max_active_runs` are conservative. `mwaa_connection_storm`
  is gated by a `force_run` DAG parameter so it cannot fire on a scheduled trigger.
- Only run the storm DAG against a disposable environment. It is designed to
  **intentionally degrade** the metadata database so you can validate the alarms.

## Upload

```bash
./upload_dags.sh <dags-bucket-name> [region]
```

Uploads DAGs to `s3://<bucket>/dags/` using `aws s3 sync`. Region defaults to
`$AWS_REGION` or `us-east-1`.

## Trigger the simulation

```bash
./trigger_simulation.sh <mwaa-environment-name> <scenario> [region]
# scenario = baseline | memory_pressure | scheduler_pressure
```

The trigger script uses the MWAA CLI token to call `dags unpause` and then
`dags trigger`. MWAA pauses newly uploaded DAGs, and a run triggered on a paused DAG
stays queued. The script works with
both `PUBLIC_ONLY` and `PRIVATE_ONLY` webserver access (from inside the VPC for the
private case). Region defaults to `$AWS_REGION` or `us-east-1`.
