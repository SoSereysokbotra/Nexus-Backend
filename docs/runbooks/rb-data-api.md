# Runbook F13: Trino unavailable while the Data API is serving

**Scenario:** Trino stops, crashes or cannot reach the metastore or the object store, while
`data-api-service` keeps serving the dashboard and other clients.
**Expected behaviour (spec §7.6 "Failure", §10.2 F13):** the Data API stays up. Each Gold answer
is kept twice: a fresh copy, reused for `nexus.data-api.cache-ttl` (24 h; a new Gold snapshot
evicts it sooner), and a last good copy with no expiry.

| Request while Trino is down | Answer |
|---|---|
| Fresh copy still valid | `200`, served as usual |
| Fresh copy expired, last good copy exists | `200` with header `Warning: stale` and `freshness.stale: true` |
| Never answered before (no copy) | `503`, `application/problem+json`, code `UPSTREAM_UNAVAILABLE`; never a partial answer |

Answers that read Trino with no Gold cache, such as the quarantine counts on the platform
pages, answer `503` too.

## Detect

- Clients see `Warning: stale` or `503` with `UPSTREAM_UNAVAILABLE`.
- The Data API log: `Answering 503 for /v1/...: ...`.
- `ServiceErrorRateHigh` (warning) for `data-api-service` fires if more than 5% of its requests
  get a `5xx` for 5 minutes. `DataApiDown` does **not** fire: the service itself is up.
- Trino's state:

  ```bash
  docker compose ps trino
  docker compose logs trino --since 10m
  ```

## Recover

1. Find out why Trino stopped (log, out of memory, the metastore or the object store down) and
   fix that first (`rb-monitoring.md`).
2. Start Trino:

   ```bash
   docker compose --profile query up -d --wait trino
   ```

3. Nothing to do in the Data API: no restart, no cache flush. The next request reads Trino again,
   and its fresh answer replaces the stale copy.

## Verify

- A request that was stale answers `200` again with no `Warning` header, and
  `freshness.snapshotId` is Gold's current snapshot.
- A request that got `503` now answers `200`.
- `ServiceErrorRateHigh` has cleared (it needs 5 minutes of normal traffic).

## Chaos test result (M6, 2026-12-22)

Run in the disposable `edl-chaos` Compose project only (`tests/chaos/test_m6_group4_data_api.py`,
marker `chaos`). The stack was the Group 3 batch stack (seeded sources, Silver, and Gold
`claims_analytics` and `claim_outcomes` published), then Trino and `data-api-service`. `chaos.yml`
sets `NEXUS_DATAAPI_CACHETTL=20s`, so a fresh copy expires during the test; everything else is
the normal configuration. Requests used the analyst API key.

`COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_group4_data_api.py`

| Step | Result |
|---|---|
| `GET /v1/claims/analytics`, Trino up | `200`, no `Warning`, 295 rows, snapshot `5608612164387745768`, 3.2 s (first read) |
| Waited 25 s (the fresh copy expired), then `docker compose stop trino` | |
| The same request | `200` with `Warning: stale`, `freshness.stale: true`, reason "The query engine is not answering, so this is the last answer the service kept." Same rows and totals as before; 1.1 s |
| `GET /v1/claims/analytics?policyType=AUTO` (never asked before) | `503` in 0.05 s, `application/problem+json`, code `UPSTREAM_UNAVAILABLE`; no `items` in the body |
| The service itself | Up (`up{service="data-api-service"} == 1`); `DataApiDown` did not fire. `ServiceErrorRateHigh` was not firing during the outage: only one request got a `503`, and the rule needs a 5% share for 5 minutes |
| Trino started again (`docker compose start trino`) | The first request with no `Warning` came 26 s after the stop, with no restart of the API |
| After recovery | Same rows and totals as before the outage; the `policyType=AUTO` question answered `200` |
| Gold check through Trino (user `data-api`) | 295 rows and 1,885 claims, the same as the answer; the answer's `snapshotId` is Gold's current snapshot |
| Memory | `edl-chaos` 2.32 GiB (limit 5.5 GiB) |

The outage was short (under 30 s), so the test shows the behaviour, not a long outage. A longer
one answers the same way: the last good copy has no expiry.

Evidence: `docs/runbooks/evidence/m6-group4/f13-data-api-trino-down.json`. Result: **PASSED**.
