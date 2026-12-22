# Runbook: Apache Superset on Gold

Superset runs in the `bi` profile (spec §15.2). It reads **Gold only**, through Trino user
`superset`. Config and example assets are in `infrastructure/superset/`; containers are in
`infrastructure/compose/bi.yml`.

## What runs where

| Service | Purpose | Exposed |
|---|---|---|
| `superset` | Web UI and API, one Gunicorn worker | `http://127.0.0.1:8088` |
| `superset-db` | Superset metadata database (PostgreSQL) | Docker network only, :5432 |
| `superset-init` | One-shot init: migrate, roles, users, Gold connection, example dashboard | none |

Only port 8088 is published, and only on `127.0.0.1` (change with `SUPERSET_HOST_PORT`).

Memory limits: `superset` 1 GiB, `superset-db` 256 MiB, `superset-init` 768 MiB (one-shot).
Measured with `docker stats --no-stream` after the live checks and a restart (4 profiles on):
`superset` about 207–222 MiB, `superset-db` about 59–60 MiB. Values vary with use.

No Redis and no Celery worker run. Async queries, alerts/reports and thumbnails are off.
Example data is never loaded (`superset load_examples` is never run).

## Setup

### Required `.env` values

Compose uses empty defaults (`${VAR:-}`) for these keys, so the other profiles still work
when they are missing. Superset and its init step refuse to start cleanly until they are set:

- `SUPERSET_DB_PASSWORD` — password of the `superset` role in `superset-db`.
- `SUPERSET_SECRET_KEY` — Superset Flask secret key (use a long random value).
- `SUPERSET_ADMIN_PASSWORD` — password for user `admin`.
- `SUPERSET_ANALYST_PASSWORD` — password for user `analyst`.

Optional: `SUPERSET_HOST_PORT` (default `8088`). `.env.example` has placeholders for all
five keys. Never commit `.env`.

If a key is empty, `superset_config.py` raises a clear error at load time and `init.sh`
prints `ERROR: <NAME> is empty; set it in .env (copy .env.example)` before it starts.

### Start and stop

Start **only** `lake`, `catalog`, `query` and `bi`. Do not run `monitoring`, `streaming` or
`spark` at the same time; measure memory with those profiles off.

```bash
docker compose --profile lake --profile catalog --profile query --profile bi up -d --build --wait
docker compose --profile bi stop
```

The first start builds `edl/superset:dev` from `infrastructure/docker/superset/Dockerfile`
(official 6.1.0 image plus `psycopg2-binary==2.9.9` and `trino[sqlalchemy]==0.330.0` in `/app/.venv`).
The Trino driver is required: without it, `GET /api/v1/dashboard/` returns 500
`Can't load plugin: sqlalchemy.dialects:trino`. `superset` waits for
`superset-db` to be healthy and `superset-init` to finish successfully. Open
`http://127.0.0.1:8088`:

- `admin` + `SUPERSET_ADMIN_PASSWORD` — full administrator.
- `analyst` + `SUPERSET_ANALYST_PASSWORD` — read-only Gold user (see below).

## Users and roles

`superset-init` creates or updates both users on every start, so changing a password in
`.env` and restarting `superset-init` (or the stack) updates the password in the metadata DB.

- **`admin`** has the built-in `Admin` role.
- **`analyst`** has a custom role named `analyst`, built from the built-in `Gamma` role plus
  `database_access` on the `Trino Gold` database (`[Trino Gold].(id:N)`).
  - Can view dashboards, explore the Gold datasets, and **save their own charts and
    dashboards**. Gamma allows this.
  - **Cannot edit** the database connection or datasets (Gamma has only read permissions on
    Database, Dataset and Datasource).
  - **Has no SQL Lab** (Gamma has no SQL Lab permissions; `Trino Gold` also has
    `expose_in_sqllab: false`) and no user, role or security admin permissions.
  - These limits are checked live.

Trino access for user `superset` is in `infrastructure/trino/rules.json`:

- catalog: `lake` is `read-only`; every other catalog is `none`;
- schema: owner is `false` everywhere; `gold` and `information_schema` are listed for
  metadata;
- tables: `SELECT` on `gold.*` only; no privileges elsewhere, including
  `information_schema` tables.

Trino file access control has no login here. These rules guard against mistakes, not against
someone who can reach the Trino port (127.0.0.1 and the compose network only).

## Initialisation and the example dashboard

`superset-init` runs `superset db upgrade`, `superset init`, then
`infrastructure/superset/init.py`. The script:

1. creates or updates `admin` and `analyst`;
2. creates the `Trino Gold` database record from
   `infrastructure/superset/assets/databases/trino_gold.yaml` if it is missing;
3. imports the example dashboard bundle from `infrastructure/superset/assets/` as `admin`
   (same v1 ZIP format as `superset import-dashboards`; one top folder);
4. creates or updates role `analyst` = Gamma permissions + `database_access` on `Trino Gold`.

`init.py` imports Superset models and import commands only after `create_app()` initializes
the app. Importing them earlier fails with `App not initialized yet`.

Example assets:

- datasets: `gold.monthly_revenue_v2` and `gold.claims_analytics` (columns match
  `processing/gold/`, checked by `tests/unit/test_superset_assets.py`);
- charts: total net revenue, net revenue by month, total claims, claims by month, claims by
  month and type;
- dashboard: **Nexus Gold: Revenue and Claims** (`slug: nexus-gold-revenue-claims`).

The import is idempotent by UUID: existing database, dataset and chart records are kept, and
the dashboard is overwritten. To apply changed dataset or chart YAML on an existing volume,
remove the Superset metadata DB volume first (see "Reset").

### What happens when Trino is down

In Superset 6.1.0, `superset import-dashboards` **does connect** to the target database in
two places:

1. `import_database` calls `add_permissions`, which lists catalogs and schemas with
   `SHOW CATALOGS` / schema queries. A Trino connection error becomes
   `SupersetDBAPIOperationalError` (`TrinoConnectionError` is a Trino `OperationalError`);
   `import_database` only catches `SupersetDBAPIConnectionError` and OAuth redirects, so
   the stock CLI import **fails** when Trino is down.
2. `import_dataset` calls `database.has_table`; Superset catches every exception there and
   logs a warning, so this step alone is not fatal.

`init.py` avoids the first failure: it creates the `Trino Gold` database record **before**
the import. `import_database` then finds the existing record by UUID and returns it without
connecting. The non-fatal `has_table` warning can still appear in the
`superset-init` log. Import therefore succeeds while Trino is down; the dashboard cannot
show data until Trino and the `lake`/`catalog` profiles are up.

## Telemetry and examples

- Superset 6.1.0 `config.py` has **no backend telemetry setting**. `SCARF_ANALYTICS` is a
  **frontend build-time** value (webpack `DefinePlugin`). The official docs say to set
  `SCARF_ANALYTICS=false` in the container; compose sets it to `false`, but the prebuilt
  official image already compiled its JavaScript, so that runtime value alone may not remove
  the Scarf pixel.
- To turn telemetry off for the running UI, `superset_config.py` removes the Scarf hosts
  (`apachesuperset.gateway.scarf.sh`, `static.scarf.sh`) from the production
  `TALISMAN_CONFIG` CSP `img-src`. The browser then blocks the pixel request.
- No example data is loaded. `init.sh` never runs `superset load_examples`.

## Live checks

1. Start only `lake`, `catalog`, `query` and `bi`:
   `docker compose --profile lake --profile catalog --profile query --profile bi up -d --build --wait`.
2. Check `docker compose ps` and `curl -fsS http://127.0.0.1:8088/health`.
3. Log in as `admin`; open **Nexus Gold: Revenue and Claims**; check the five charts render.
4. Log in as `analyst`:
   - view the dashboard and explore a Gold dataset;
   - save a test chart and dashboard (allowed);
   - try to edit the database connection, edit a dataset, open SQL Lab, and open user/role
     admin. All must be denied.
5. Check Trino rules as user `superset` (Gold `SELECT` works; `silver`/`bronze`/other
   catalogs fail).
6. Stop Trino and test start/init while Trino is down: `superset-init` must finish and
   Superset must start (charts error until Trino is back).
7. Measure memory with `docker stats --no-stream` for `superset` and `superset-db`, then
   update `infrastructure/VERSIONS.md`.
8. Check the browser network log: no request to `*.scarf.sh` completes.

### Automated check in the E2E suite

`tests/e2e/test_superset.py` repeats items 1, 3, 4 (the denials) and 5 on every E2E run
(`scripts/run_e2e.py`, nightly in CI), on a metadata database that run created:

- the dashboard has its five charts, and each chart's query (built from the chart's saved
  `params`, as the charts carry no saved `query_context`) answers with rows for `admin` and
  for `analyst`;
- total net revenue, total claims and the sum of net revenue by month equal Gold in Trino;
- the `analyst` gets `403` when editing the database or a dataset, deleting a dataset or
  running SQL Lab;
- the `superset` Trino user reads Gold and is refused Silver and the `system` catalog. The
  E2E lake has no Bronze table in Trino (no stream runs there), so the Bronze rule is left
  to `tests/unit/test_trino_rules.py`.

It does not look at the charts in a browser, start without Trino (item 6) or check the Scarf
requests (item 8). First run (2026-12-22): 7 Superset tests passed; net revenue 40,506,261.77
and 1,885 claims in both Superset and Trino; Superset and its database added about 0.43 GiB.

### Last live check (2026-12-21)

All items above passed with only `lake`, `catalog`, `query` and `bi` running:

- `GET /health` returned 200; `admin` login returned 200; dashboard
  **Nexus Gold: Revenue and Claims** loaded with its 5 charts.
- Chart data totals from the Superset API match Trino as user `superset`:
  net revenue 40,892,074.28; claims 1,956; claimed amount 12,660,216.32; approved
  amount 7,876,869.03.
- `analyst`: view dashboard, view dataset, explore query, and save chart/dashboard
  worked (test chart/dashboard deleted after the check). Edit database, edit
  dataset, SQL Lab, user admin and role admin returned 403.
- Trino as `superset`: `SELECT` on `gold` worked; `silver.customers`, the Bronze
  snapshot table and the `system` catalog were denied; `SHOW TABLES FROM
  lake.silver` returned no rows.
- With Trino stopped: `superset-init` finished (exit 0, `Superset init: complete`),
  Superset restarted and served `/health` with 200, and chart data returned 400
  errors. After Trino returned, chart data worked again.
- A second full `up -d --wait` finished with exit 0.
- Memory measured: `superset` 207–222 MiB, `superset-db` 59–60 MiB.
- CSP `img-src` has no Scarf hosts; a headless Chrome network log of `/login/`
  had 0 requests to `*.scarf.sh`.

## Reset

```bash
docker compose --profile bi stop
docker volume rm edl_superset-db-data
```

The metadata database is recreated by `superset-init` on the next start. Do not use
`docker compose down -v`: it removes the other named volumes too, including the source
databases.
