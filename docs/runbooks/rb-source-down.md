# Runbook F1: source database unavailable

**Scenario:** a source database is down or unreachable during extraction.
**Expected behaviour:** the extraction retries with exponential backoff, then fails after 3 retries. The watermark is unchanged and no Bronze batch is committed. Dependent Silver tasks do not run; unrelated entities continue. The next scheduled or manual run catches up without data loss.

## Detect

- Airflow task `extract_*` is red for an entity (for example `ingest_crm_customers.extract_customers`).
- The task log shows `connection` / `could not connect` errors after the retries.
- `platform_meta.batch_runs` has no new `COMMITTED` row for the entity and the watermark did not move.

```bash
docker compose --profile orchestration --profile sources ps
docker compose exec -T airflow airflow dags list-runs -d ingest_crm_customers
```

## Recover

1. Check the source container and its health:

   ```bash
   docker compose --profile sources ps crm-db
   docker compose --profile sources logs crm-db --tail 100
   ```

2. Restart the source database if it is stopped (only the service you own):

   ```bash
   docker compose --profile sources up -d crm-db
   ```

   For a non-local source, fix the network or credentials in `.env` first; never commit the change.

3. Re-run the failed DAG (or wait for the hourly schedule). The extraction starts again from the unchanged watermark, so it picks up everything that was missed:

   ```bash
   docker compose exec -T airflow airflow dags trigger ingest_crm_customers
   ```

   Locally you can also test the DAG:

   ```bash
   docker compose exec -T airflow airflow dags test ingest_crm_customers 2026-12-16T06:00:00Z
   ```

4. The Bronze asset triggers `build_silver`, which processes only the pending batch.

## Verify

- The extraction task succeeds and a new `COMMITTED` batch appears.
- The watermark advanced only after the commit.
- No duplicate rows: re-running the same window gives the same `batch_id` and Bronze files.
- `build_silver` succeeds and the Silver row count is stable or increased by the new changes only.
- `python -m orchestration.checks freshness` reports `OK`.

## Rehearsal (M5)

Rehearsed on 2026-12-16 (times in UTC), with every run started by Airflow's own scheduler:

| Time | What happened |
|---|---|
| 12:15:28 | The phone number of synthetic customer 30004 was changed in `crm-db`, so there was one change to lose |
| 12:15:29 | `crm-db` stopped |
| 12:15:48–12:27:03 | `ingest_crm_customers` made 4 attempts (12:15:48, 12:18:04, 12:21:06, 12:26:18) and failed. The CRM watermark stayed at 08:03:17.702491 and no batch was added |
| 12:16:03 | `ingest_claims` succeeded; its asset triggered `build_silver`, which succeeded at 12:17:32 |
| 12:27 | `crm-db` started again and the failed task cleared |
| 12:27:35 | Batch `e8b05ab317c1503f` committed: 1 row, window 07:58:17.702491 → 12:27:35.016878 |
| 12:32:55 | `build_silver` succeeded; Silver run `36a1e989fc13bd35` upserted 1 row |

The change arrived once, in one batch. The Gold reconciliation suite passed 6 of 6 afterwards; it
checks that source rows equal Silver rows plus quarantined rows, so a lost or extra row would fail it.

## Chaos test result (M6, 2026-12-22)

Run in the disposable `edl-chaos` Compose project only (`tests/chaos/test_m6_f1.py`, marker `chaos`):

`COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_f1.py`

| Check | Result |
|---|---|
| Before state | Baseline incremental `crm.customers` extraction committed; one customer was changed through `PATCH /v2/customers/{id}` (`city`); source count/checksum, watermark and batch rows recorded |
| Failure | `crm-db` stopped with `docker compose -p edl-chaos ... stop crm-db`; extraction exited non-zero with `status: FAILED` and a connection error in its logs |
| No partial commit | Watermark unchanged; no new batch row added or committed |
| Recovery | `crm-db` started again; incremental extraction committed batch `1fd1c2246c64721c` (1 row, window `2026-12-22T02:15:57.840202Z..2026-12-22T02:21:46.456969Z`) |
| Reconciliation | Bronze count equalled the source window count and checksum; the changed customer appeared once with the new city; source table count/checksum unchanged; watermark moved exactly to the window end; one new COMMITTED batch |
| Cleanup | Finalizer restarted `crm-db` even on failure; session finalizer removed only `edl-chaos` (`down -v`); `edl-chaos` containers and volumes = 0 after the run |

Result: **PASSED** (no lost row, no duplicate row). Group memory at start: 1.95 GiB (limit 5.8 GiB).
`PipelineStale` did not fire (2 h threshold not reached). Live `SourceServiceDown` evidence from
the same group run is in `docs/runbooks/evidence/m6-group1/source-service-down-alert.txt`.
