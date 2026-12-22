# Runbook F5: Spark batch job crash mid-write

**Scenario:** a Spark batch job (Silver or Gold) fails or crashes while running.
**Expected behaviour:** the Iceberg commit never happens, so readers continue to see the previous snapshot. Temporary files may remain under `_staging/` and are removed by `lake_maintenance.clean_staging`. Airflow retries the Spark task once after 5 minutes (timeout 60 minutes).

## Detect

- An Airflow task (`build_*` in `build_silver`, `build_and_publish_gold`, or a maintenance/backfill task) is red.
- The log ends with a Spark exception or a non-zero exit code.
- Iceberg snapshot tables still show the previous snapshot and commit time for the affected table.

Check the last snapshot from Spark/Trino:

```sql
SELECT snapshot_id, committed_at, summary['edl.as-of-date']
  FROM lake.gold."payment_delinquency$snapshots"
 ORDER BY committed_at DESC LIMIT 3;
```

## Recover

1. Read the task log and fix the cause (for example Docker DNS, object store down, out of memory, code bug).
2. Ensure the Spark cluster is up:

   ```bash
   docker compose --profile spark up -d --wait
   ```

3. Re-run the failed task from the Airflow UI, or rerun the DAG for the same logical date:

   ```bash
   docker compose exec -T airflow airflow dags test publish_gold 2026-12-16T06:00:00Z
   ```

   For a manual single-dataset retry:

   ```bash
   docker compose --profile spark exec -T spark-runner /usr/local/bin/edl-spark-submit \
     /opt/edl/processing/gold/build.py --dataset payment_delinquency
   ```

4. If a later `lake_maintenance` run is due, its `clean_staging` task removes stale `_staging/` files older than one day.

## Verify

- The failed table's previous snapshot was untouched during the failure.
- The rerun publishes a new snapshot for all datasets and `reconciliation_checks` passes.
- `lake_maintenance` completes and `_staging/` is clean.

## Rehearsal (M5)

Rehearsed on 2026-12-16 (times in UTC) with an Airflow run of `publish_gold`, as of 2026-12-14:

| Time | What happened |
|---|---|
| 16:00:40 | `build_and_publish_gold` started; `monthly_revenue` and `monthly_revenue_v2` published |
| 16:02:23 | The Spark driver was killed with `kill -9` while it wrote `customer_360`: two new data files existed, nothing was committed |
| 16:02:33 | Trino still read snapshot `7757239901661165878`, with the same 9,931 rows and checksum (`961bff3a9d31`) |
| 16:07:23 | Airflow's retry started, 5 minutes after the failure |
| 16:09:23 | All six datasets published; `customer_360` is `1906496500069986099` with the same checksum |
| 16:09:44 | Reconciliation passed 6 of 6 |

Two related findings from the same day:

- **A crash during a commit can leave a table lock behind.** When the Docker engine crashed, a
  maintenance job died holding the metastore lock of `bronze.payments_cdc`. The lock was still there 25
  minutes later, so the retry could only wait. The metastore now runs Hive's lock clean-up, which
  removed that lock by itself (`scripts/init_metastore_config.py`). After such a crash, expect up to about
  8 minutes before the table accepts commits again.
- **Files of a killed write stay in the bucket.** No table refers to them, so readers are not affected, but
  nothing deletes them yet: `clean_staging` covers `_staging/` only (§9.1 lists orphan files).

## Chaos test result (M6, 2026-12-22)

Run in the disposable `edl-chaos` Compose project only (`tests/chaos/test_m6_group3.py`, marker
`chaos`). The stack seeded the sources with the generator (`--size small`), extracted customers,
policies and claims, built Silver and published `gold.claims_analytics`. Silver and Gold ran as
one-shot Spark jobs with the BATCH role, as Airflow's tasks do.

`COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_group3.py -k f5`

| Step | Result |
|---|---|
| 30 policies sold through `POST /v1/policies`, then extracted | One pending Bronze batch (`1c0909ad7fb1eefc`, 30 rows) |
| Silver build of `policies` started, then `docker kill` (SIGKILL) 4.7 s after its run was recorded | The run stayed `RUNNING` in `silver_runs` (nothing could mark it failed); the batch was still pending |
| Silver after the kill | Same snapshot (`4608425816247150143`), same 23,257 rows: readers saw the previous state, not part of the batch |
| Retry (Airflow's retry, here by hand) | A new run read the still-pending batch: 30 rows read, 30 loaded, `COMMITTED`; no batch left pending |
| Source vs Silver | 23,356 source rows: 23,287 in Silver, unchanged, and 69 in quarantine (seed rows that fail DQ). No extra, changed or duplicate rows |
| Memory | `edl-chaos` 0.92 GiB (limit 5.5 GiB) |

**Finding:** a killed run is left `RUNNING` in `silver_runs` for good. It does no harm: the Gold
gate and the next build look only at `COMMITTED` runs, and the retry gets a new run id. But a
`RUNNING` row older than the task timeout (60 minutes) means the job died; do not wait for it.

Evidence: `docs/runbooks/evidence/m6-group3/f5-silver-killed.json`. Result: **PASSED**.
