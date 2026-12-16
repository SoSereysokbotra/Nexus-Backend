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
and `--full` merges without removing them. That recovery is not rehearsed.
