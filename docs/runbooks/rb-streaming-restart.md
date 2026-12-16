# Runbook F4: streaming job crash or stall

**Scenario:** a Spark Structured Streaming job crashes or stops consuming its Kafka topic.
**Expected behaviour:** no data loss. Kafka retains the events and the Debezium connector keeps its stored offsets. The health-check DAG detects the stall, restarts the stream container and the connector once, and fails the task if the stream is still unhealthy. The stream resumes from its Spark checkpoint; Silver `MERGE` is idempotent.

## Detect

- `streaming_healthcheck` fails with `StreamingStalled` / `streaming health check failed`.
- Connector state is not `RUNNING` (Debezium task failed), or consumer lag is above the limit (default 10,000), or the stream has lag > 0 with no checkpoint progress for more than 5 minutes (`STREAM_STALE_SECONDS`, default 300).
- An idle stream with lag 0 is healthy even if its last checkpoint is old: Spark writes checkpoints only when it consumes new messages.

Run the check by hand without restarting:

```bash
docker compose exec -T airflow python -m orchestration.healthcheck --no-restart
```

## Recover

The DAG restarts an unhealthy stream once automatically. To do it by hand from the host:

```bash
# restart the Spark stream container
docker restart edl-stream-payments-cdc-1     # or edl-stream-policy-events-1

# restart the Debezium connector through Kafka Connect
curl -X POST "http://localhost:8083/connectors/payments-cdc/restart?includeTasks=true&onlyFailed=false"
curl -X POST "http://localhost:8083/connectors/policy-outbox/restart?includeTasks=true&onlyFailed=false"
```

Do not run `docker compose up` from inside the Airflow container: bind mounts resolve against the Airflow container filesystem. The health check uses `docker compose ps -a -q` and `docker restart` for that reason.

If the connector is stuck or its slot is lost, follow `rb-replication-slot.md` (M4) for the connector side.

## Verify

```bash
docker compose exec -T airflow python -m orchestration.healthcheck --no-restart
```

- Both connectors and all tasks are `RUNNING`.
- Lag drains to 0 (or below the limit) and the checkpoint timestamp advances while messages are waiting.
- Re-running a consumed batch leaves Silver row counts and content unchanged (idempotent `_record_id` / version guard).

## Rehearsal (M5)

Rehearsed on 2026-12-16 (times in UTC), with the scheduled DAG doing the recovery:

| Time | What happened |
|---|---|
| 12:45:52 | The payments stream container was killed |
| 12:45:57 | Payment 221281 was completed through `payment-service` while the stream was down |
| 12:50:12 | The 12:50 run of `streaming_healthcheck` found the container stopped and a lag of 1, and restarted the container and the connector |
| 12:51:00 | The run succeeded: both were healthy again |
| 12:51:20 | Epoch `stream_payments_cdc:a438b9b5:10` committed exactly 1 row; the lag returned to 0 |

An earlier run, at 12:35, reported a failure although its restart had worked: it checked again at once,
while the connector was still restarting. The check now waits up to 120 seconds for the recovery.
