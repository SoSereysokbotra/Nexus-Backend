# Runbook F10: bad transformation logic deployed

**Scenario:** a Silver or Gold transformation bug is deployed and produces wrong numbers or fails reconciliation/DQ checks.
**Expected behaviour:** the §8.5 DQ gate blocks the publish (error rate above 5%) or reconciliation fails; the job keeps the previous Gold snapshot. Iceberg lets us roll a table back to the previous snapshot, and Bronze is immutable so the tables can be rebuilt after the code is fixed.

## Detect

- `publish_gold` fails at `dq_gate`, `build_and_publish_gold`, or `reconciliation_checks`.
- A Gold dataset reports `status: BLOCKED` or `FAILED` and keeps its previous snapshot.
- Reconciliation reports a mismatch between Gold and the source systems.

## Recover

1. Stop automatic publishes (pause `publish_gold` in the Airflow UI or keep it paused).
2. Find and fix the code. Revert the bad commit on a branch and deploy the fixed image/code:

   ```bash
   git log --oneline -5 -- processing/gold processing/silver
   git revert <bad-commit>
   ```

3. If a bad Gold snapshot was already published, roll the affected table back to the last good snapshot. Run it as Spark SQL in the runner:

   ```bash
   docker compose --profile spark exec -T -w /tmp spark-runner /usr/local/bin/edl-spark-submit \
     --class org.apache.spark.sql.hive.thriftserver.SparkSQLCLIDriver spark-internal \
     -e "CALL lake.system.rollback_to_snapshot('gold.customer_360', <good_snapshot_id>)"
   ```

   Check the snapshot list first:

   ```sql
   SELECT snapshot_id, committed_at, summary
     FROM lake.gold."customer_360$snapshots"
    ORDER BY committed_at DESC LIMIT 5;
   ```

4. Rebuild the affected table from Bronze with the fixed code:

   ```bash
   docker compose --profile spark exec -T spark-runner /usr/local/bin/edl-spark-submit \
     /opt/edl/processing/gold/build.py --dataset customer_360 --full
   ```

   Silver can be rebuilt the same way with `processing/silver/build.py --tables <entity> --full`.

5. Re-run `publish_gold` for the same date and confirm reconciliation passes.

## Verify

- Trino queries show the corrected rows for the affected table.
- `reconciliation_checks` passes.
- The published snapshot's `edl.as-of-date` summary matches the expected day.
- The old bad snapshot remains in history if a later audit needs it (rollback only moves the current pointer).

## Rehearsal (M5)

Rehearsed on 2026-12-16 (times in UTC), with Gold as of 2026-12-14:

| Time | Step | Result |
|---|---|---|
| 15:55:18 | Publish `customer_360` with the gate set to 1%, after a full Silver rebuild of customers (130 of 10,065 rows quarantined, 1.29%) | `BLOCKED`, exit code 1; the snapshot stayed at `7757239901661165878` |
| 15:56:19 | Publish `policy_performance` from a copy of the code that counts claims as paid when they are approved | Published as `3311512294989289719`; claims paid rose from 7,033,467.10 to 7,099,971.69 |
| 15:56:43 | Reconciliation | 1 failed, 5 passed: it caught the wrong numbers |
| 15:57:09 | Roll back to `2456382660846402123` | Same content checksum as before (`39326568d63a`); reconciliation 6 of 6 |
| 15:58:23 | Rebuild with the correct code and `--full` | New snapshot `1497507509410525869`, same checksum; reconciliation 6 of 6 |

The table's `$history` lists the bad snapshot with `is_current_ancestor = false`.

The gate was lowered for the rehearsal because the data holds 1.3% bad rows, under the normal 5% limit. A
limit of 0 does not always block: the rate comes from the latest Silver run, which may have no bad rows.

**Limit of this runbook:** a bad *Silver* rule also leaves wrongly rejected rows in the quarantine table,
and `--full` merges without removing them. The M6 test below shows the size of it. Until it is fixed,
mark those rows by hand after the rebuild: set `resolution_status` to `IGNORED` (spec §8.4) for the
`OPEN` rows whose `quarantined_at` is the bad run's time and whose key is back in Silver. Until then
`edl_quarantine_open` is too high.

## Chaos test result (M6, 2026-12-22)

Run in the disposable `edl-chaos` Compose project only (`tests/chaos/test_m6_group3.py`, marker
`chaos`), on the same stack as F5 (`rb-batch-failure.md`). The bad deploy was a copy of
`processing/silver/specs.py` in which the policies step lower-cases `status`
(`F.lower` instead of `F.upper`). It was mounted over the real file in the Spark container for one
run, so the repository never held the bad code. The gate stayed at its normal 5%.

`COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_group3.py -k f10`

| Step | Result |
|---|---|
| `--full` Silver build of `policies` with the bad code | `COMMITTED` with 23,356 of 23,356 rows quarantined (POL-003: `status` is not a contract code), error rate 100% |
| Silver during the bad state | Unchanged: no row passed DQ, so the MERGE wrote nothing |
| Gold publish of `claims_analytics` | `BLOCKED`, exit code 1: `error rate over 5.00%: policy.policies 23356/23356 (100.00%)` |
| Gold during the bad state | Same snapshot (`7152707391740199280`) and checksum: readers kept the last good numbers |
| `--full` Silver build with the repository's code | 23,287 loaded, 69 quarantined (0.30%, the seed's bad rows) |
| Gold publish again | `PUBLISHED`, new snapshot `7521375382292853986`, 295 rows, **same checksum** as before the bad deploy |
| Source vs Silver | 23,287 rows in Silver, unchanged; the same 69 in quarantine as before |
| Memory | `edl-chaos` 0.98 GiB (limit 5.5 GiB) |

**Finding (the limit above, now measured):** after the recovery `silver.quarantine_policies` held
23,356 `OPEN` rows, up from 69. The good rebuild does not resolve the rows the bad run rejected,
because they have the same `_record_id` as the rows it loaded. Silver and Gold are correct; only
the quarantine table and `edl_quarantine_open` are wrong. A fix belongs in the Silver loader
(resolve `OPEN` rows whose key was loaded by a later run).

No Gold rollback was needed: the gate stopped the publish. Rolling back a published snapshot is
covered by the M5 rehearsal above.

Evidence: `docs/runbooks/evidence/m6-group3/f10-bad-transformation.json`. Result: **PASSED**.
