# Runbook F8: schema change at a source

**Scenario:** a source table's columns no longer match its contract (`contracts/<source>/<entity>.yaml`):
a column was added, removed, renamed, or its type changed, usually by a Flyway migration in a
service that shipped without a contract update.
**Expected behaviour (spec §11):** before each batch of a PostgreSQL table source, the extractor
compares `information_schema.columns` with the contract (`ingestion/drift.py`) and pushes
`edl_schema_drift_columns{source, entity, change}`.

| Change | What the extractor does | Alert |
|---|---|---|
| Column the contract does not map (`added`) | Goes on; the column is not selected, so Bronze does not hold it | Info: `SchemaDriftUnmappedColumn` |
| Integer widened, or decimal precision changed with the same scale (`compatible`) | Goes on; values are cast to the contract type, and a value that does not fit fails the batch | Warning: `SchemaDriftCompatibleType` |
| Optional column removed (`removed`) | Goes on; the column is loaded as NULL | Critical: `SchemaDriftBreaking` |
| Required column removed (non-nullable, key or watermark), renamed, or type changed incompatibly (`removed`, `changed`) | **Stops before Bronze**: the batch is FAILED with `SchemaDriftError`, nothing is written, the watermark holds | Critical: `SchemaDriftBreaking` |

A rename shows up as one `removed` plus one `added` column. Document sources (claims) are not
covered by this check: their drift lands in `_raw_document` (spec §11).

## Detect

- One of the three alerts above, with `source` and `entity` labels.
- The extraction task for that entity is red. Its log has a `schema_drift` event (level ERROR for
  a breaking change) and the batch result says `SchemaDriftError: <contract>: schema drift: ...`,
  naming every changed column.
- In `platform_meta`:

  ```sql
  SELECT batch_id, status, window_start, error FROM batch_runs
   WHERE source_system = 'policy' AND source_entity = 'policies'
   ORDER BY started_at DESC LIMIT 3;
  ```

- The current difference, column by column (run it against the source database):

  ```sql
  SELECT column_name, data_type, is_nullable, numeric_precision, numeric_scale
    FROM information_schema.columns
   WHERE table_schema = 'public' AND table_name = 'policies'
   ORDER BY ordinal_position;
  ```

## Recover

Nothing is lost while extraction is stopped. The rows stay in the source, and the watermark
has not moved, so the first good run reads the whole held window. Do not move the watermark by
hand and do not edit Bronze.

1. Find the migration that made the change (`services/<service>/src/main/resources/db/migration`)
   and decide with its owner which side is wrong.
2. **The source is wrong** (an accident, or the migration shipped too early): revert the change
   at the source with a new migration. Then rerun the extraction.
3. **The change is intended:** update the contract in a pull request:
   - map the new or renamed column, change the type, or make the column nullable;
   - raise `version` for a breaking change (spec §11.1);
   - update the Silver spec (`processing/silver/specs.py`) and DQ rules that use the column;
   - add the column to the Silver table (Iceberg `ALTER TABLE ... ADD COLUMN` or a rename).

   Deploy it, then rerun the extraction.
4. For an `added` column that the lake needs: after the contract maps it, replay the extractor
   over the window where the column already had values
   (`python -m ingestion.extract <contract> --window-start ... --window-end ...`), then rebuild
   Silver for that entity.
5. A compatible type change only needs the contract bump. Make it before values start to
   overflow the old contract type.

## Verify

- The next extraction is COMMITTED, and its `window_start` is the same as the failed batch's (the
  watermark from before the stop, minus the overlap).
- `edl_schema_drift_columns` is 0 for every `change`, and the alert has cleared.
- The next Silver build is COMMITTED and Silver matches the source again.

## Chaos test result (M6, 2026-12-22)

Run in the disposable `edl-chaos` Compose project only (`tests/chaos/test_m6_group3.py`, marker
`chaos`), on the same stack as F5 (`rb-batch-failure.md`). The extractor ran on the host and
pushed to the `edl-chaos` Pushgateway; Prometheus evaluated the real alert rules. The source
changes were made with `ALTER TABLE` as the Postgres superuser, as a migration would.

`COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_group3.py -k f8`

| Step | Result |
|---|---|
| `ADD COLUMN loyalty_tier text`, 3 policies sold, extraction | `COMMITTED` (33 rows with the overlap); `loyalty_tier` is not in the Bronze file; `SchemaDriftUnmappedColumn` (info) fired; the Silver build loaded the batch |
| 3 more policies sold (`30034`–`30036`), then `RENAME COLUMN billing_frequency TO billing_cycle` | |
| Extraction | Exit code 1, batch `4c420cb517f1ecb7` `FAILED`: `SchemaDriftError: policy.policies: schema drift: billing_frequency removed (required by the contract) BREAKING; billing_cycle added; loyalty_tier added`. Nothing was written to Bronze; the watermark stayed at 09:42:04 |
| Alert | `SchemaDriftBreaking` (critical, `source=policy`, `entity=policies`) active 19 s after the failed batch |
| Silver build | `SKIPPED`: no new committed batch. The 3 held policies were not in Silver |
| Recovery: rename back, drop `loyalty_tier`, extraction | `COMMITTED`, window start 09:37:04, the same start as the failed batch: the held window was read, 6 rows |
| Alerts | Both cleared (the extractor pushed zeros) |
| Source vs Silver | 23,362 source rows: 23,293 in Silver, unchanged, including the 3 held policies; 69 in quarantine (seed rows that fail DQ) |
| Memory | `edl-chaos` 0.95 GiB (limit 5.5 GiB) |

While the column was renamed, `policy-service` would have failed to sell policies, because its
inserts name `billing_frequency` (not tested: the test sold none in that time). In production the same migration would
break the service too, which is why a migration and its contract change ship together (spec §11).

Evidence: `docs/runbooks/evidence/m6-group3/f8-schema-drift.json` and
`schema-drift-breaking-alert.txt`. Result: **PASSED**.
