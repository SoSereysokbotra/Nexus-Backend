# Runbook F11: Claims API slow or rate-limiting (429, latency)

**Scenario:** the Claims extraction API (`claims-service`, `GET /v1/claims`) is slow or returns
`429 Too Many Requests` during extraction.
**Expected behaviour:** the extractor honours `Retry-After`, backs off, resumes from the stored
cursor, and the batch completes with the same rows and checksum. The batch is slower but complete.
`5xx` and timeout errors back off up to 5 attempts per page, then the extractor retry policy takes
over (spec §5.1).

## Detect

- The extractor log shows retry lines or `Claims API returned 429` / `5xx` messages.
- The batch summary shows a longer `duration_s` but still `COMMITTED`.
- Where monitoring is on, Prometheus shows `edl_api_extract_retries_last_run{source="claims",reason="429"}`
  above 0 (pushed by the extractor when `PUSHGATEWAY_URL` is set).
- `PipelineSlow` can fire when the last run is over 2× its 7-day median duration. That alert needs
  7 days of history; it was not triggered live in Group 1.

## Recover

1. Read the extractor log and confirm the cause: `429` with `Retry-After`, a slow response, or a
   `5xx`/timeout.
2. If a chaos-profile fault is active on `claims-service` (only in `edl-chaos`), turn it off with
   the admin key. The `/chaos` endpoints require the `admin` API key (spec §13):

   ```bash
   curl -s -X DELETE http://127.0.0.1:8084/chaos \
     -H "Authorization: ApiKey $ADMIN_API_KEY"
   curl -s http://127.0.0.1:8084/chaos \
     -H "Authorization: ApiKey $ADMIN_API_KEY"
   ```

   Do not lower the API rate limit. The extractor must pace itself and honour `Retry-After`.
3. Check `claims-service` and `claims-db` health, then let the next scheduled run or Airflow retry
   finish the batch. A retried batch resumes from `batch_runs.cursor` instead of page 1:

   ```bash
   docker compose -p edl-chaos exec -T claims-service \
     curl -fsS http://127.0.0.1:8084/actuator/health/readiness
   ```

## Verify

- The batch is `COMMITTED` with the expected `row_count` and a non-null stored cursor when it
  spanned more than one page.
- Bronze row count equals the source claims count in the window; `claim_id` values are unique.
- Re-running the same window after recovery gives the same `batch_id` and the same content
  checksum (no duplicates, no lost rows).
- Existing tests prove the `429` retry and cursor-resume behaviour:
  - `tests/unit/ingestion/test_sources_api.py` (`Retry-After`, repeated 429s, cursor resume).
  - `tests/integration/ingestion/test_extract_live.py::test_throttled_claims_api_completes_under_429` and
    `::test_killing_claims_extractor_mid_run_resumes_from_stored_cursor`.

## Chaos test result (M6, 2026-12-22)

Run in the disposable `edl-chaos` Compose project only
(`tests/chaos/test_m6_f11.py`, marker `chaos`, with the chaos-only compose override that enables
the guarded `chaos` Spring profile on `claims-service`):

`COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_f11.py`

| Check | Result |
|---|---|
| Reused tests | `tests/unit/ingestion/test_sources_api.py`: 9 passed; live 429 throttling and cursor-resume tests: 2 passed (`docs/runbooks/evidence/m6-group1/f11-reused-tests.txt`) |
| Chaos admin auth | `PUT /chaos` with the extractor key was refused; the admin key applied `latencyMs=250` |
| Slow API proof | Direct probe of `GET /v1/claims` took 0.30 s; the bounded extraction (16 claims over several pages, page size 6, forced `min_interval_s=0`) committed batch `80258f012691aba4` in 1.312 s |
| Cursor and counts | Cursor was stored in `batch_runs`; rows = 16 = source count; unique `claim_id`s = 16 |
| Recovery and checksum | Latency reset to 0 with `DELETE /chaos`; replay of the same window returned the same `batch_id`, same files, same raw content checksum and Bronze checksum `(16, '913088394e45bdfa4737e10b3b5a09015b74961db75e673802582b53aaae88a9')` |
| Cleanup | Chaos fault reset in a finalizer; session finalizer removed only `edl-chaos` (`down -v`); `edl-chaos` containers and volumes = 0 after the run |

Result: **PASSED**. No lost or duplicate claim. `PipelineSlow` was not triggered (needs 7 days of
history); no live alert was claimed for F11 in Group 1.
