# Runbook F12: policy outbox delivery

**Scenario:** policy-service commits a policy change, but delivering its event is interrupted
(Kafka Connect stopped or killed, the `policy-outbox` connector failed), or the business
transaction itself rolls back.
**Expected behaviour (spec §4.3, §5.2, ADR-020):** the policy row and its `outbox` row are written
in one transaction. A rolled-back transaction leaves neither. A committed outbox row stays in
`policy_db` until Debezium reads it from the WAL (slot `debezium_policy_outbox_slot`) and the event
router publishes it to `nexus.policy.events`. Delivery is at least once: after a crash Kafka can
hold an event twice. `stream-policy-events` keeps each `event_id` once in
`silver.policy_events` (EVT-001).

## Detect

There is no outbox-specific alert. Look for:

- Connector status not `RUNNING`, or Kafka Connect down:

  ```bash
  docker compose ps kafka-connect policy-service
  curl -s http://127.0.0.1:8086/connectors/policy-outbox/status
  ```

- Outbox rows newer than the last event in Kafka. Rows stay for 24 h (`OutboxCleanupJob`), so a
  growing count of recent rows while the topic does not grow means delivery has stopped:

  ```sql
  -- policy_db
  SELECT count(*), max(occurred_at) FROM outbox WHERE occurred_at > now() - interval '1 hour';
  ```

- A long stop also shows as `ReplicationSlotWALHigh` for `debezium_policy_outbox_slot`
  (`rb-replication-slot.md`).

## Recover

1. Do not insert, copy or delete outbox rows by hand, and never drop the slot. The rows and
   the slot are the record of what must still be sent.
2. Start Kafka Connect (`docker compose --profile streaming up -d kafka-connect`), or restart a
   failed connector after fixing its cause (`rb-streaming-restart.md`).
3. Wait for `RUNNING`. After a worker restart the connector can stay `UNASSIGNED` for up to
   5 minutes (`rb-kafka-down.md`); restart it only after about 10 minutes.
4. The stream needs nothing: it resumes from its checkpoint
   (`s3a://platform/checkpoints/stream_policy_events`).

## Verify

- Every outbox row since the interruption has its `event_id` in `nexus.policy.events` (the
  `event_id` record header).
- `silver.policy_events` holds each `event_id` once, with no DLQ entry.

## Chaos test result (M6, 2026-12-22)

**Rolled-back transaction.** The existing Java test
`PolicyApiIT#rolledBackTransactionProducesNoPolicyAndNoOutboxEvent` (Testcontainers Postgres
set up like `policy-db`) passed: a rolled-back sale leaves no policy row and no outbox row.

```bash
cd services && ./mvnw -pl policy-service -am verify \
  -Dit.test='PolicyApiIT#rolledBackTransactionProducesNoPolicyAndNoOutboxEvent' -Dtest=NONE \
  -Dsurefire.failIfNoSpecifiedTests=false
```

**Interrupted delivery.** Run in the disposable `edl-chaos` Compose project only
(`tests/chaos/test_m6_group2b_outbox.py`, marker `chaos`). The stack was `policy-db`,
`policy-service`, Debezium (`policy-outbox`), Kafka, `stream-policy-events`, the lake, the catalog
and monitoring. Policies were sold through the real API (`POST /v1/policies`).

`COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_group2b_outbox.py`

| Check | F12a: Connect stopped | F12b: Connect killed (SIGKILL) |
|---|---|---|
| Changes | 5 sales and 2 activations while `kafka-connect` was stopped: 7 committed outbox rows | 15 sales, then `kill` at once (no clean shutdown, no offset commit), then 10 more sales while it was down: 25 outbox rows |
| While down | Topic unchanged (0 records); the rows waited in `policy_db` | All 15 burst events had reached Kafka before the kill |
| Recovery | Connector `RUNNING` by itself 12 s after the start, no restart | The same, 12 s |
| Kafka | Each of the 7 events exactly once (`event_id` header) | All 25 events present. The topic grew by 47 records: the 15 burst events came twice, and the 7 F12a events were sent again (the killed worker had not stored their offsets). At-least-once, as designed |
| Silver | 12 events, one per outbox row, no DLQ, no quarantine | 37 events, one per outbox row: every copy was removed by EVT-001 (`event_id`); no DLQ, no quarantine |
| Memory | `edl-chaos` 2.62 GiB | 2.73 GiB (limit 5.5 GiB) |

There is no outbox alert, and none fired: the outages were seconds long, far below
`ConsumerLagHigh` or `StreamingStalled`.

Evidence: `docs/runbooks/evidence/m6-group2/f12a-outbox-connect-stopped.json` and
`f12b-outbox-connect-killed.json`. Result: **PASSED**.
