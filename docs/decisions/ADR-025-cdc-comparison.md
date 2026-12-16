# ADR-025: Table CDC for payments and transactional outbox for policy events

| | |
|---|---|
| **Status** | Accepted (2026-12-16) |
| **Date** | 2026-12-16 |
| **Decided by** | M4 delivery (observations from the running stack) |
| **Related** | [ADR-003](ADR-003-table-formats.md) (append-only Iceberg CDC Bronze), ADR-020 (transactional outbox for policy events; table CDC for payments) |
| **Spec references** | §3.3, §4.3, §4.4, §5.2, §5.3, §6.2 of the [technical specification](../architecture/technical-specification.md) |

## Context

M4 implements two CDC styles side by side:

- **Table CDC** for `payment_db.public.payments`: Debezium's PostgreSQL connector reads the
  WAL through the `pgoutput` plugin and publishes row images (`before` / `after`) to
  `nexus.payment_db.public.payments`, keyed by `payment_id`.
- **Transactional outbox** for policy domain events: `policy-service` writes an `outbox` row in
  the same database transaction as the policy change. Debezium's Outbox Event Router reads
  `public.outbox` and routes `aggregate_type = Policy` to `nexus.policy.events`, with the event
  payload as the value and `event_id`, `event_type`, `event_version`, `occurred_at` as headers.

Both feed Spark Structured Streaming jobs that append to Iceberg Bronze and merge into Silver.
The spec requires an ADR comparing the two styles, written after M4 with real observations.

## Decision

Keep **both styles**, chosen by source table and by what the downstream needs:

1. **Table CDC** stays for `payments`: the payment table is the operational state, the
   consumers are the platform's own Silver tables, and no application change is acceptable or
   needed. Every insert, update and hard delete must reach Silver with the row's full image.
2. **Transactional outbox** stays for policy business events: the event is a versioned contract
   owned by `policy-service`, not a copy of a table row. Deduplication is by `event_id`, and
   the event survives the service being stopped right after the commit.
3. The `policy.policies` table itself stays on batch extraction. Table state and business
   events are separate ingestion paths for separate entities (§3.3).

## Comparison, as built and observed in M4

| Aspect | Payment table CDC | Policy outbox events |
|---|---|---|
| Event shape | Row `before` / `after` images with the Debezium envelope (`op`, `source.lsn`, `txId`) | Business event payload (`PolicyCreated`, `PolicyActivated`, …) with header metadata |
| Coupled to database schema | Yes: a column rename changes every event | No: the payload is a versioned contract (`event_version`), validated by `EVT-002` |
| Needs application change | No | Yes: `policy-service` writes the outbox row in the same transaction |
| Ordering key | `source.lsn`, compared with the stored `_source_version`; message key `payment_id` | `event_id` deduplication; message key `aggregate_id` keeps one policy's events ordered |
| Delete handling | Hard delete arrives as `op = 'd'`; a delete before the insert becomes a tombstone | Policy events are facts; the outbox row is deleted after 24 h by the service |
| Operational catch | Batch versions must be rebased once from `updated_at` (µs, ~1.7e15) to CDC LSNs (~2e8) by `cutover_payments.py` | Debezium snapshot + Outbox Event Router; no version scale conflict |
| Schema of Silver | `silver.payments`, current state, guarded `MERGE` | `silver.policy_events`, append-only fact table, `MERGE` on `event_id` |
| Live latency in M4 | 1,000 `PENDING → COMPLETED` updates: p95 **54.6 s** to Silver, p50 49.5 s (15 s trigger) | 25 committed status changes: p95 **35.5 s** to Silver, p50 34.9 s; 1 event per commit |
| Delivery guarantees observed | Debezium snapshot + stream equals the M3 batch path: 157,665 batch rows compared, 0 missing, 0 differing | 25 commits → 25 events; a rolled-back outbox insert produced 0 events; killing `policy-service` after the commit still delivered the event (F12) |
| Poison handling | Spark DLQ `_dlq/payments_cdc/` with raw bytes and reason; stream keeps running | Spark DLQ `_dlq/policy_events/`; malformed headers/payload split between DLQ and quarantine |

**When to choose which**

- Use table CDC when the source table is the contract, the platform replicates state, and
  the application cannot or should not be changed. Accept the schema coupling and the need
  for `REPLICA IDENTITY FULL` and a publication.
- Use an outbox when the event is a business fact that other systems consume, when events
  must be exactly the ones the application committed (no invented or lost events), and when
  the payload must evolve independently of the table schema.

## Consequences

**Positive**
- Payments need no application change, and hard deletes are captured.
- Policy events are decoupled from the `policies` schema, versioned, and transactional with
  the state change.
- Both paths share the same Iceberg append-only Bronze protocol, the same epoch idempotency
  (`edl.stream-query`, `edl.stream-id`, `edl.stream-epoch`) and the same DLQ/quarantine flow.

**Negative / risks**
- Two CDC styles mean two sets of operating knowledge and two connectors.
- Table CDC carries all row columns and exposes the database schema; a breaking column change
  is a breaking event change.
- The outbox requires a cleanup job (24 h retention) and loses rows if cleanup runs before
  Debezium has read them; the interval must stay above the Debezium lag.

## Verification

- `tests/integration/streaming/streaming_checks.py`: 31 checks pass, including deletes,
  duplicate/out-of-order replays, DLQ, quarantine, compaction, cutover and batch equivalence
  (157,665 rows, 0 differing).
- Live M4 run on SeaweedFS: 1,000 payment updates p95 54.6 s; 25 policy changes → 25 events
  p95 35.5 s; rolled-back outbox insert absent; killed service event delivered; live Bronze
  tables compacted to 1 file per day with only `append` / `replace` snapshots.

## Alternatives considered

| Option | Why not chosen |
|---|---|
| Table CDC for policy events too | Consumers would couple to the `outbox` / `policies` schema; the business event contract would be lost |
| Outbox for payments too | Every payment lifecycle transition would need a service change and a new event type; row state is what Silver needs |
| Dual write from `policy-service` to PostgreSQL and Kafka | Loses events on a crash between the two writes and invents events on a failed commit |
