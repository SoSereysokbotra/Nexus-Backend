# ADR-012: Streaming jobs run as long-lived services, supervised by Airflow

| | |
|---|---|
| **Status** | Accepted (2026-12-17) |
| **Date** | 2026-12-16 |
| **Decided by** | Project owner (M5 review), from the observations of the M4 and M5 builds |
| **Related** | [ADR-025](ADR-025-cdc-comparison.md) (the two CDC streams), [ADR-014](ADR-014-airflow-localexecutor.md) (Airflow in one container) |
| **Spec references** | §5.2, §9.1, §10.2 (F4), §15.2 of the [technical specification](../architecture/technical-specification.md) |

## Context

`stream_payments_cdc` and `stream_policy_events` are Spark Structured Streaming queries that
never finish. Airflow schedules work that starts, ends and is retried: a task that never ends
holds a worker slot for ever, has no meaningful duration or success, and dies with every
scheduler restart or deployment. Something must still notice when a stream stops, because Gold
must not be published from a stalled stream (§9.2).

## Decision

1. Each stream is a **compose service** (`streaming-jobs` profile, `restart: unless-stopped`).
   Docker keeps the process alive; the Spark checkpoint and the Iceberg epoch tag make every
   restart exactly-once (§5.2, §10.1).
2. Airflow **supervises and never hosts** it. `streaming_healthcheck` runs every 5 minutes and
   checks that the container is running, that the Debezium connector and its tasks are
   `RUNNING`, and that a stream with waiting messages is making progress.
3. An unhealthy stream is restarted **once**, container and connector, and gets 120 seconds to
   recover. If it is still unhealthy the task fails, which is the `StreamingStalled` signal.
4. `publish_gold` reads the same health report as its freshness check for payments. A stream
   with no lag is fresh however old its last checkpoint is, because Spark writes a checkpoint
   only when messages arrive.

## Consequences

**Positive**
- Airflow can be stopped, upgraded or rebuilt without touching the streams.
- One definition of "healthy" serves both the alert and the Gold gate.

**Negative / risks**
- The check needs the Docker socket inside the Airflow container, which is equivalent to root
  on the host. That is acceptable on a laptop with ports bound to 127.0.0.1 and **not**
  acceptable on a shared host. There, the orchestrator's own liveness probes (for example
  Kubernetes) should do the restart, and the DAG should only report.
- The check only restarts a container that already exists. It cannot create one, because
  compose bind mounts resolve against the Airflow container's filesystem.
- Detection takes up to 5 minutes. No data is lost in that time: Kafka keeps the events.
- The two streams need about 1.3 GiB. On the 6 GiB reference VM they do not fit next to Spark
  batch and Trino, so a full demo starts and stops them by hand (§15.2).

## Verification

F4 rehearsal on 2026-12-16, with the scheduled DAG doing the recovery
([rb-streaming-restart.md](../runbooks/rb-streaming-restart.md)):

- 12:45:52Z the payments stream was killed; 12:45:57Z payment 221281 was completed through
  `payment-service` while it was down.
- The 12:50 scheduled run found the container stopped and a lag of 1, restarted both parts at
  12:50:12Z, and succeeded at 12:51:00Z.
- Epoch 10 committed exactly 1 row at 12:51:20Z and the lag returned to 0.

The first attempt exposed a defect: the check ran again at once, saw the connector still
restarting, and reported a failure although the recovery had worked. The 120-second recovery
window fixes it and is unit-tested.

## Alternatives considered

| Option | Why not chosen |
|---|---|
| Airflow task that runs the stream | Holds a LocalExecutor slot for ever; killed by the task timeout and by every scheduler restart |
| `Trigger.AvailableNow` runs every few minutes from Airflow | Fits Airflow well and frees memory between runs, but pays a Spark start (about 30 s) each time and gives up the M4 latency result (p95 under 60 s). The best fallback if memory ever matters more than latency |
| Docker restart policy only | Restarts a crashed process but cannot see a stall or a failed connector, and tells nobody |
