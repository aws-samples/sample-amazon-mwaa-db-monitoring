# simulation/

Airflow DAGs that generate realistic load against the MWAA metadata database, so you
can see the dashboard light up and validate that the alarms fire. These use
**fictitious workloads** — no real data is processed.

## The DAGs

| DAG | What it demonstrates | Expected dashboard impact |
|---|---|---|
| `mwaa_baseline_etl` | A benign ETL running every 15 minutes (5 tasks, light XCom, small sleeps). Run continuously to establish a healthy baseline. | Steady connections (~10-20), flat memory, scheduler heartbeat healthy. |
| `mwaa_connection_storm` | Reproduces the full cascade failure from the referenced COE. A small fan-out (4 tasks) each opens **75 real, persistent connections** to the metadata DB and keeps every backend busy with a 256 MB `work_mem` sort for 5 minutes. Optimized for `mw1.small` with MaxWorkers=2. | DatabaseConnections spikes past 120 (Critical), FreeableMemory collapses below 256 MB (Critical), DB CPU pegs, scheduler heartbeat dies, web server returns 504s. |
| `mwaa_scheduler_pressure` | Creates hundreds of tiny dynamic tasks (default 500) to stress the scheduler loop via dynamic task mapping. | Scheduler heartbeat dips, write latency and queue depth rise. |

All DAGs are idempotent, have conservative default concurrency, and use only
in-memory Python — except `mwaa_connection_storm`, which deliberately opens
direct connections to the Airflow metadata database to reproduce the cascade.

## How `mwaa_connection_storm` reproduces the cascade

The earlier version used FANOUT=12 tasks with 25 connections each, relying on
many parallel tasks. On `mw1.small` with MaxWorkers=2, the environment only has
~10 Celery task slots. Tasks ran mostly serially, so peak connections never
exceeded ~24, far below the Warning (80) and Critical (120) thresholds.

The current version is optimized for the `mw1.small` / MaxWorkers=2 constraint:

- **Reduced FANOUT (4 tasks)**: All 4 tasks fit within the ~10 available slots
  and run truly in parallel.
- **More connections per task (75)**: Even 2 concurrent tasks give 150
  connections, above the 120 Critical threshold.
- **Moderate work_mem (256 MB)**: Each backend allocates memory, gradually
  driving FreeableMemory below the Critical threshold without immediately
  OOM-killing backends.
- **Sustained sorts (2M rows)**: CPU and memory pressure per connection.
- **Ramped connection opening**: Connections open in batches of 15 with brief
  pauses to avoid mass-rejection from the DB.
- **Barrier synchronization**: All threads within a task wait until every
  connection is established before starting the hold timer, maximizing the
  sustained overlap window for alarm evaluation.

This drives the chain:

`connection spike → DB memory exhaustion → swap → CPU spike → engine crash → web server 504s`

Because the connections are opened directly (bypassing Airflow's ORM pool), the
storm size is independent of worker autoscaling: `(concurrent tasks) × connections_per_task`.

### Target alarm thresholds

These are the default thresholds of the `monitoring/` stack. The storm targets 300
connections, so it crosses them on `mw1.small` without any threshold overrides.

| Alarm | Condition | How the DAG triggers it |
|---|---|---|
| DB-Connections-Critical | DatabaseConnections > 120 for 1× 1-min period | 4 tasks × 75 conns = 300 target; held for 5 min (far exceeds threshold) |
| DB-Connections-Warning | DatabaseConnections > 80 for 2× 5-min periods | Ramp-up plus the 5-minute hold usually covers two 5-minute periods; raise `hold_seconds` if it doesn't fire |
| DB-FreeableMemory-Critical | FreeableMemory < 256 MB for 1× 1-min period | 256 MB work_mem × 300 backends gradually exhausts DB RAM |

The 512 MB freeable-memory warning comes from the MWAA recommended alarms
(`MWAA-<env>-DatabaseFreeableMemory`, average < 512 MB for 3× 5-min periods), not
from the `monitoring/` stack.

### Tunable conf knobs

| key | default | effect |
|---|---|---|
| `force_run` | — | **required**; storm refuses to run without it |
| `connections_per_task` | `75` | real DB connections each task opens |
| `hold_seconds` | `300` | storm duration (hard-capped at 900) |
| `work_mem_mb` | `256` | per-backend sort memory → RAM pressure |
| `sort_rows` | `2000000` | rows sorted per query → CPU + memory |
| `xcom_payload_kb` | `256` | optional extra write-path pressure |
| `ramp_batch_size` | `15` | connections opened per batch during ramp-up |
| `ramp_delay_seconds` | `2` | delay between batches to avoid instant rejection |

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

The trigger script uses the MWAA CLI token to call `dags trigger`, so it works with
both `PUBLIC_ONLY` and `PRIVATE_ONLY` webserver access (from inside the VPC for the
private case). Region defaults to `$AWS_REGION` or `us-east-1`.
