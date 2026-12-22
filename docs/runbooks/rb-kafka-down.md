# Runbook F2: Kafka broker down

**Scenario:** the Kafka broker (`kafka`) stops while the source keeps changing.
**Expected behaviour (spec §10.2):** Debezium pauses and the Postgres replication slot keeps the
WAL of every change made meanwhile. When the broker is back, the connector resumes from its stored
offsets by itself; the stream resumes from its checkpoint. No change is lost. Changes may be
published twice (at-least-once); Silver removes the copies by `_record_id` and the LSN version
guard.

## Detect

There is **no alert for a stopped broker**: `StreamingStalled` is guarded by `kafka_brokers > 0`,
so it stays silent while Kafka is down (by design: it reports a stalled stream, not a stopped
profile). Look for:

- Kafka Connect log: `Connection to node ... could not be established` and `disconnected`.
- Stream log (`stream-payments-cdc`): `UnknownHostException: kafka` or `Connection to node`;
  the stream container may exit and be restarted by Docker (`restart: unless-stopped`).
- Prometheus: `up{job="kafka-exporter"} == 0`, and `kafka_brokers` has no current value.
- The connector status can still say `RUNNING`: Debezium waits; it does not fail the task.

```bash
docker compose ps kafka kafka-connect stream-payments-cdc
curl -s http://127.0.0.1:8086/connectors/payments-cdc/status
```

Check that the slot is holding the WAL (it grows while the broker is down):

```sql
-- payment_db, as postgres
SELECT active, confirmed_flush_lsn,
       pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn) AS retained_bytes
FROM pg_replication_slots WHERE slot_name = 'debezium_payments_slot';
```

## Recover

1. Start the broker and wait until it is healthy:

   ```bash
   docker compose --profile streaming up -d kafka
   docker compose ps kafka
   ```

2. **Wait for the connector; do not restart it at once.** After an outage the Kafka Connect
   worker rejoins its group, then keeps the connector `UNASSIGNED` for up to
   `scheduled.rebalance.max.delay.ms` (5 minutes by default) before it takes it back. A restart
   call in that time is accepted (`202`) but only runs when the hold ends. Poll the status:

   ```bash
   curl -s http://127.0.0.1:8086/connectors/payments-cdc/status
   ```

3. Only if the connector or its task is still not `RUNNING` about 10 minutes after the broker
   came back, restart it (`rb-streaming-restart.md`):

   ```bash
   curl -X POST "http://127.0.0.1:8086/connectors/payments-cdc/restart?includeTasks=true&onlyFailed=false"
   ```

4. The stream needs nothing: Docker restarts its container if it exited, and it resumes from its
   checkpoint (`s3a://platform/checkpoints/stream_payments_cdc`).

Never drop the replication slot to "fix" a broker outage: the slot is what keeps the changes
(`rb-replication-slot.md`).

## Verify

- Connector and task are `RUNNING`; the topic's end offsets grew by at least the number of
  changes made during the outage (more is normal: at-least-once delivery).
- The slot's `retained_bytes` falls back to a few KB.
- The stream caught up: its last committed micro-batch reached the topic's end offsets, and its
  log shows new `stream_micro_batch` lines.
- Source and Silver agree: same row count and the same content checksum for `payments`.

## Chaos test result (M6, 2026-12-22)

Run in the disposable `edl-chaos` Compose project only (`tests/chaos/test_m6_group2a.py::test_f2_kafka_broker_down`,
marker `chaos`). The stack was the payments stream alone: `payment-db`, `payment-service`,
Debezium, Kafka, `stream-payments-cdc`, the lake, the catalog and monitoring.

`COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_group2a.py`

| Check | Result |
|---|---|
| Outage | `kafka` stopped for 154 s; 10 payments inserted and 3 completed meanwhile |
| Detection | Connect log: `connection to node`, `disconnected`, `TimeoutException`, `UnknownHost`; stream log: the same; `up{job="kafka-exporter"}` = 0. Connector status still said `RUNNING`. `StreamingStalled` and `ConsumerLagHigh` did not fire (expected: guarded by `kafka_brokers > 0`) |
| WAL kept | Slot `debezium_payments_slot` inactive during the outage, `confirmed_flush_lsn` unchanged at `0/19E5840`, retained WAL grew from 14,424 to 20,440 bytes |
| Connector recovery | Resumed by itself, no restart: `RUNNING` and all 13 changes published 15 s after the broker was healthy |
| Delivery | The topic grew by 30 records for 13 changes: Debezium sent changes again after the reconnect (at-least-once) |
| Data | Stream caught up to the end offsets; source and Silver: 30 rows each, same checksum `5021e5db…e559`; no lost row, no duplicate row in Silver |
| Memory | `edl-chaos` peak 2.80 GiB (limit 5.5 GiB) |

An earlier run the same day (same test, 150 s outage) showed the slow path of step 2 of
**Recover**: the worker rejoined its group 2 minutes after the broker returned, then held the
connector `UNASSIGNED` for exactly 5 minutes (`scheduled.rebalance.max.delay.ms`). A restart sent
in that time was accepted but ran only when the hold ended. The connector then resumed from its
stored LSN without any loss (source and Silver equal, slot drained to 56 bytes). Total time to
resume: about 7 minutes. The test now waits up to 10 minutes before it restarts anything.

Evidence: `docs/runbooks/evidence/m6-group2/f2-kafka-down.json`. Result: **PASSED**.
