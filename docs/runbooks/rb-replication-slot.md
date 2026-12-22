# Runbook F3: replication slot holds WAL

**Scenario:** Debezium stops reading a Postgres replication slot (Kafka Connect stopped, the
connector failed or paused) while the database keeps writing.
**Expected behaviour (spec §10.2, §12.2):** the slot keeps every WAL segment from its
`restart_lsn` onwards, so no change is lost, but the WAL grows on the database's disk.
`ReplicationSlotWALHigh` fires when a slot holds more than 1 GB for 5 minutes. When Debezium reads
again, it sends the missed changes and the slot drains. From the next checkpoint on, Postgres
may delete the old segments or keep them for reuse (up to `max_wal_size`, 1 GB by default).

Slots: `debezium_payments_slot` (payment_db, table CDC) and `debezium_policy_outbox_slot`
(policy_db, the outbox).

## Detect

- Alert `ReplicationSlotWALHigh` (critical): `pg_replication_slots_pg_wal_lsn_diff > 1e9` for
  5 min, labels `slot_name` and `database`. The value comes from `postgres-exporter-payment` or
  `postgres-exporter-policy`.
- Grafana dashboard `03-streaming-cdc`, panel *Replication slot WAL retained (bytes)*.
- The slot is `active = false`, and its `wal_status` says whether the WAL is still safe:

```sql
-- the source database, as postgres
SELECT slot_name, active, wal_status, confirmed_flush_lsn,
       pg_size_pretty(pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)) AS held,
       current_setting('max_slot_wal_keep_size') AS keep_limit
FROM pg_replication_slots;
```

`wal_status` `reserved` or `extended` is safe. `unreserved` or `lost` means Postgres has removed
or will remove WAL the slot needs, and Debezium will have to snapshot again. This platform runs
with `max_slot_wal_keep_size = -1` (no limit), so the slot is never invalidated; the risk is the
disk instead.

Then find why nothing reads the slot:

```bash
docker compose ps kafka-connect
curl -s http://127.0.0.1:8086/connectors/payments-cdc/status
curl -s http://127.0.0.1:8086/connectors/policy-outbox/status
```

Check the free space of the database volume:

```bash
docker compose exec payment-db sh -c "df -h /var/lib/postgresql/data; du -sh /var/lib/postgresql/data/pg_wal"
```

## Recover

1. **Never drop the slot** to free disk: that loses every change it holds, and Debezium must
   snapshot again. Free space elsewhere if the disk is nearly full.
2. Start the reader again:
   - Kafka Connect stopped: `docker compose --profile streaming up -d kafka-connect`.
   - Connector or task `FAILED` or `PAUSED`: fix the cause in its log, then restart or resume it
     (`rb-streaming-restart.md`).
3. Wait for the connector to be `RUNNING`. After a restart of the Connect worker it can stay
   `UNASSIGNED` for up to 5 minutes (`scheduled.rebalance.max.delay.ms`, see
   `rb-kafka-down.md`); restart it only after about 10 minutes.
4. Do not force a checkpoint, and do not delete files in `pg_wal`. At its next checkpoint
   (`checkpoint_timeout`, 5 minutes by default) Postgres frees the segments the slot no longer
   needs, but it may keep up to `max_wal_size` (1 GB) of them for reuse. So `pg_wal` on disk may
   not shrink at once; that is normal.

## Verify

- The slot is `active = true`, and the held WAL (`restart_lsn`) falls to a few MB within minutes.
- `pg_wal` on disk stops growing. It may stay near `max_wal_size` for a while (reused
  segments), which is not a fault.
- `ReplicationSlotWALHigh` clears.
- The topic grew by at least the number of changes made while the slot was not read.
- The stream caught up, and source and Silver agree (count and checksum).

## Why the slot moves when payments are quiet

A slot moves only when Debezium confirms an LSN, and Debezium confirms only the position of a
record it has sent. A plain Debezium heartbeat does not move it. So when `payments` is quiet but
other tables in `payment_db` write WAL, the slot would hold that WAL until the next payment
change. The `payments-cdc` connector therefore runs a heartbeat query every 10 s:

```
heartbeat.action.query = SELECT pg_logical_emit_message(true, 'edl-heartbeat', now()::varchar)
```

- It is a logical message, so no extra table is needed.
- It must be **transactional** (`true`): after a restart Debezium skips WAL until it sees a
  commit, so a non-transactional message never counts.
- A Kafka Connect `Filter` (predicate `TopicNameMatches nexus\.payment_db\.message`) drops the
  message record before Kafka. Connect still stores the dropped record's offset, so the slot
  moves on and no topic receives the heartbeat. Do not use `message.prefix.exclude.list` for
  this: it drops the message inside Debezium, and then the slot does not move.

`policy-outbox` does not need this: every write policy-service makes to `policy_db` comes with
an outbox insert, which Debezium reads.

## Chaos test result (M6, 2026-12-22)

Run in the disposable `edl-chaos` Compose project only
(`tests/chaos/test_m6_group2b_wal.py::test_f3_replication_slot_holds_wal`, marker `chaos`). The
stack was the payments stream plus `postgres-exporter-payment`.

`COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_group2b_wal.py`

| Check | Result |
|---|---|
| Safety | `max_slot_wal_keep_size = -1`; 950 GB free on the data volume; the slot was never dropped |
| Outage | `kafka-connect` stopped for 337 s; 10 payments inserted and 3 completed meanwhile |
| WAL | 1.2 GB written through the disposable table `chaos_wal_filler` (not in the publication) in 9 steps of 8 WAL switches. Slot inactive, `wal_status` `extended`, held 1,197,567,048 bytes |
| Alert | `ReplicationSlotWALHigh` fired (`slot_name=debezium_payments_slot`, `database=payment_db`, value 1.197e9), 328 s after the WAL passed the target. `StreamingStalled` stayed silent: Kafka was up and the idle stream kept reporting progress |
| Recovery | Connector `RUNNING` by itself 23 s after Connect started, no restart. Slot drained 133 s after the start: 744 bytes held from `restart_lsn`. The alert cleared |
| Disk | `pg_wal` stayed at 1.22 GB after the drain (segments kept for reuse, as described in **Recover**) |
| Data | The topic grew by exactly 13 events; the stream caught up; source and Silver: 30 rows each, same checksum `128daed0…2b5a`; no DLQ entry (the filler table never reached Kafka) |
| Memory | `edl-chaos` peak 2.75 GiB (limit 5.5 GiB) |

**Finding, fixed.** The first full run failed: Debezium resumed and sent all 13 changes, but the
slot stayed at 1.2 GB (`confirmed_flush_lsn` did not move), because nothing in the filler WAL
was a record for Debezium to send. A small probe stack proved it: 393 MB stayed held for
4 minutes after the resume and drained at once after one payment change. Of five heartbeat
variants tried live, only the one in **Why the slot moves** drained the slot after a connector
restart without writing to any topic. The spec (§5.2) already required this ("the replication
slot advances even when the table is quiet"); the connector now does it.

Evidence: `docs/runbooks/evidence/m6-group2/f3-replication-slot-wal.json` and
`replication-slot-wal-alert.txt`. Result: **PASSED**.
