# Runbook F7: malformed CDC event (dead-letter queue and replay)

**Scenario:** a CDC event on `nexus.payment_db.public.payments` cannot be parsed (bad JSON, no
`op`, no LSN, a bad `payment_id`, or a contract column of the wrong type).
**Expected behaviour (spec §5.2, §10.2):** the stream writes the event to the dead-letter queue
(DLQ) and goes on with the rest of the micro-batch. Nothing of it reaches Bronze or Silver. A person
inspects it, fixes it, and replays it once with `processing/streaming/replay_dlq.py`.

## Detect

There is **no alert for DLQ records**. `DQErrorRateHigh` is about Silver DQ rules, not the DLQ.
Look for:

- The stream log: a `stream_micro_batch` line with `"dlq": <n>` above 0.
- DLQ files: `s3a://bronze/_dlq/payments_cdc/stream=<query id>/epoch=<n>/` (Parquet). Each row
  keeps the raw key and bytes, `topic`, `partition`, `offset`, `kafka_timestamp`,
  `error_reason`, `failed_at` and `_batch_id`.

```bash
docker compose logs stream-payments-cdc | grep stream_micro_batch | grep -v '"dlq": 0'
```

## Inspect

Read the DLQ (read-only; one throwaway Spark container in local mode, no cluster):

```bash
SPARK_STORAGE_ROLE=STREAMING docker compose --profile spark,catalog,lake,streaming run --rm --no-deps \
    -e SPARK_MASTER=local[2] spark /opt/edl/tests/chaos/stream_checks.py status
```

The output has `dlq.payments_cdc`: one entry per record with its `stream`, `epoch`, `partition`,
`offset`, `error_reason` and `raw_payload`. The record ID for a replay is
`stream=<stream>/epoch=<epoch>/partition=<partition>/offset=<offset>`.

## Fix and replay (once)

1. Find the cause. If the source system sent it, fix the source or the connector first, so new
   events are good.
2. Write the corrected event: the same envelope (`before`, `after`, `op`, `source.lsn`), with
   only the wrong field fixed. Keep its LSN, so Silver's version guard still orders it correctly.
3. Replay it:

   ```bash
   SPARK_STORAGE_ROLE=STREAMING docker compose --profile spark,catalog,lake,streaming run --rm --no-deps \
       -e SPARK_MASTER=local[2] spark /opt/edl/processing/streaming/replay_dlq.py \
       --dlq-name payments_cdc \
       --record-id 'stream=<id>/epoch=<n>/partition=<p>/offset=<o>' \
       --payload '<corrected JSON on one line>'
   ```

   The command:
   - refuses an unknown DLQ, a bad record ID, or a record that is not in the DLQ;
   - checks the corrected event with a fast pre-check, then with the stream's own
     `parse_events`; it refuses the event unless the stream would accept it;
   - writes a ledger row to `s3a://bronze/_dlq_replays/payments_cdc` **before** it sends;
   - sends the event once to its original topic, with `edl.replay.*` headers (record ID, original
     topic, partition, offset, error reason, batch ID, SHA-256 of the original and corrected
     payloads, time, attempt 1).
4. The normal stream picks it up and applies it like any other event.

**Only one attempt per record.** A second replay of the same record ID is refused (exit code 2,
`already replayed`). If the send failed after the ledger row was written, the command says the
record is blocked: check the topic for the record (by its `edl.replay.record_id` header) before
you do anything by hand. Remove the ledger row only if the record was not sent.

## Verify

- The replay printed `"status": "REPLAYED"` and the topic grew by exactly 1.
- The stream log shows the next micro-batch with `"dlq": 0`.
- Silver has the corrected row once; Bronze has one row for it.
- The ledger has one row for the record ID; a second replay is refused.

## Chaos test result (M6, 2026-12-22)

Run in the disposable `edl-chaos` Compose project only
(`tests/chaos/test_m6_group2a.py::test_f7_malformed_event_goes_to_the_dlq_and_is_replayed_once`,
marker `chaos`), on the live payments stream.

| Check | Result |
|---|---|
| Poison event | Payment 9000001 (a test-only id) sent to Kafka with `amount: "ten"`, then one real payment (id 31) inserted in `payment_db` |
| The stream went on | DLQ got 1 record, `error_reason = invalid_contract_column_type`; the stream log counted `dlq: 1`; payment 31 reached Silver; source and Silver equal (31 rows) |
| Nothing leaked | No Silver or Bronze row for 9000001 before the replay |
| Replay | `replay_dlq.py` with record ID `stream=f6c20516-…/epoch=3/partition=0/offset=22` and `amount: "25.00"`: `REPLAYED`, topic +1, all `edl.replay.*` headers present, one ledger row |
| Result | Silver has 9000001 once, amount 25.00, version (LSN) 7000001; Bronze has exactly 1 row for it; DLQ count unchanged |
| Only once | Second replay of the same record: refused, exit code 2, `already replayed`; topic unchanged |
| Data | Source and Silver: 31 rows each, same checksum; no duplicate |

Evidence: `docs/runbooks/evidence/m6-group2/f7-dlq-replay.json`. Result: **PASSED**.
