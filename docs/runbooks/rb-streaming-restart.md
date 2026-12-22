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

# restart the Debezium connector through Kafka Connect (its REST API is on host port 8086;
# 8083 on the host is payment-service)
curl -X POST "http://127.0.0.1:8086/connectors/payments-cdc/restart?includeTasks=true&onlyFailed=false"
curl -X POST "http://127.0.0.1:8086/connectors/policy-outbox/restart?includeTasks=true&onlyFailed=false"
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

## Chaos test result: F4 stream crash (M6, 2026-12-22)

Run in the disposable `edl-chaos` Compose project only
(`tests/chaos/test_m6_group2a.py::test_f4_stream_job_crash`, marker `chaos`). Airflow was not
running, so this tests the alert and the restart, not the health-check DAG (the M5 rehearsal above
covers the DAG).

| Check | Result |
|---|---|
| Crash | `stream-payments-cdc` stopped at 04:54:42 UTC; 10 payments inserted and 3 completed meanwhile |
| Kafka keeps the events | All 13 changes published; the checkpoint stayed at micro-batch 4 |
| Alert | `StreamingStalled` (critical) fired 610 s after the stop (300 s of no progress, plus `for: 5m`); evidence `streaming-stalled-alert.txt` |
| Restart | `docker compose start stream-payments-cdc`; the stream resumed from its checkpoint and committed micro-batch 5 up to the topic's end offsets |
| Alert cleared | `StreamingStalled` resolved after the restart |
| Data | Source and Silver: 41 rows each, same checksum; no lost row, no duplicate |
| Idle stream | 120 s after the catch-up, with no new data, the last progress report was 4 s old |

**Fixed by this test:** before the fix, an idle stream stopped reporting progress. Spark 3.5+ reports
an idle query with `onQueryIdle`, not a progress event, and the listener ignored it. In the first
run the last progress was 205 s old after 2 minutes of idle, so `StreamingStalled` would have fired
on a quiet, healthy stream within about 10 minutes. The listener now pushes the progress time
(and lag 0) on idle too (`processing/streaming/common.py`, `ingestion/metrics.record_stream_idle`).

Result: **PASSED**. Evidence: `docs/runbooks/evidence/m6-group2/f4-stream-crash.json`.

## F6: duplicate events

**Scenario:** the same CDC event arrives more than once. This is normal with at-least-once delivery,
for example after a broker or connector restart (F2 saw 30 records for 13 changes).
**Expected behaviour:** Bronze keeps every delivery (append-only); Silver does not change, because
its `MERGE` only applies an event with a higher LSN (`_source_version`) than the row has.
**Recovery:** none needed.

### Chaos test result (M6, 2026-12-22)

`tests/chaos/test_m6_group2a.py::test_f6_duplicate_cdc_event` read one real Debezium event
(payment 22, partition 1, offset 22) and sent it twice more to the same topic and partition.

| Check | Result |
|---|---|
| Kafka | The topic grew by exactly 2; both copies in the same partition |
| Bronze | 50 → 52 rows; only `append` snapshots |
| Silver | Checksum unchanged (`5021e5db…e559`); source and Silver 30 rows each, equal |
| DLQ | Unchanged: a duplicate is not a malformed event |

Result: **PASSED**. Evidence: `docs/runbooks/evidence/m6-group2/f6-duplicate-event.json`.
