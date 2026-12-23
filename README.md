# Enterprise Data Lake: Nexus Insurance

A portfolio data-engineering project: a medallion data lake (Bronze → Silver → Gold) for
Nexus Insurance, a fictional insurer with four independent source systems. Everything runs
locally on one laptop with Docker.

- **Design:** [technical specification](docs/architecture/technical-specification.md), the source of truth.
- **Decisions:** [architecture decision records](docs/decisions/README.md).
- **Versions:** [pinned images and tools](infrastructure/VERSIONS.md).

## Status

Milestones **M1–M6** (Foundation, Data Lake Architecture, Distributed Processing, Streaming and CDC, Orchestration, Enterprise Operations — spec §18) are built. One M2 check, claims extraction under a forced low rate limit, is still open. M7 is partly built: HDFS, YARN and Hive run on the laptop; the Azure deployment and the 50M-row benchmark are postponed.

| Part | What exists |
|---|---|
| Source systems | Four Spring Boot services (Java 21), each owning its database: customers (PostgreSQL), policies (PostgreSQL), payments (PostgreSQL), claims (MongoDB) |
| Data generator | Seeds a realistic history through a "legacy import" path, then drives live traffic through the service APIs; injects known defects with a ground-truth manifest |
| Object storage | SeaweedFS over the S3 API only, one bucket per layer, per-component keys generated from one access matrix |
| Ingestion | Incremental batch extractors for all four sources → Bronze Parquet with lineage metadata, staging and atomic commit, watermarks in `platform_meta`. Claims come through the Claims extraction API (`GET /v1/claims`, keyset paging, resumable cursor, `429` handling); `CLAIMS_SOURCE=mongo` uses the M1 path |
| File ingestion (M2) | A vendor's files land in `landing/external/`, are validated against their contract and land in Bronze once per checksum; a bad file goes to `_rejected/` with a reason |
| Silver & DQ (M2) | PySpark + Iceberg merges into current-state Silver tables with E.164 phone normalization, `_dq_orphan` flagging/re-checks, `quarantine_<entity>` (`FIXED_AT_SOURCE` auto-resolution), and `dq_results` metrics |
| Gold & Trino (M3) | Spark standalone cluster, Hive Metastore, Trino read-only catalog, DQ gate circuit breaker, five Gold datasets (`customer_360`, `monthly_revenue_v2`, `claims_analytics`, `policy_performance`, `payment_delinquency`), reconciliation suite, and Pandas-vs-Spark benchmarks |
| Streaming & CDC (M4) | Kafka (KRaft), Kafka Connect with Debezium: `payments-cdc` (PostgreSQL table CDC, 3 partitions) and `policy-outbox` (Outbox Event Router). Spark Structured Streaming jobs append to append-only Iceberg Bronze and merge into Silver: `silver.payments` (CDC, cut over from batch) and `silver.policy_events` (facts). DLQ, quarantine, exactly-once epoch checks, nightly Bronze compaction and retention |
| Data contracts & public data | `contracts/<source>/<entity>.yaml`, OpenAPI specs, and two calibrated public datasets ([data-sources.md](docs/data-sources.md)) |
| Orchestration (M5) | Airflow 3.4.1 with LocalExecutor, nine DAGs for extraction, Silver/Gold publication, maintenance, streaming health checks and entity backfills; F1/F4/F5/F10 runbooks; a NiFi proof of concept for claims ingestion |
| Operations & serving (M6) | Prometheus, Alertmanager and seven Grafana dashboards; chaos tests F1–F13 with runbooks; `data-api-service` with PII masking and an audit log; Superset on Gold; the E2E suite |
| Hadoop & Hive (M7, partly) | Silver and Gold on HDFS with Spark on YARN by configuration only; HiveServer2 over the same tables ([ADR-027](docs/decisions/ADR-027-hadoop-and-hive-on-the-laptop.md)) |

The evidence for M5 is in spec §18: three unattended simulated days, a backfill that reproduces the same Gold, the rehearsed runbooks and a passing full CI run. Its decisions are [ADR-012](docs/decisions/ADR-012-streaming-as-supervised-service.md), [ADR-014](docs/decisions/ADR-014-airflow-localexecutor.md) and [ADR-026](docs/decisions/ADR-026-nifi-comparison.md). The evidence for M6 and M7 is in spec §18 too.

## Prerequisites

- **Docker** with Compose v2.20 or newer. On Windows, Docker Desktop on WSL2 with a memory
  limit, so the host stays usable on 16 GB. In `%UserProfile%\.wslconfig`:
  ```ini
  [wsl2]
  memory=11GB
  processors=6
  ```
  Then run `wsl --shutdown` and restart Docker Desktop.
- **[uv](https://docs.astral.sh/uv/)** for Python. It installs the pinned Python 3.12 itself.
- **JDK 21 (Eclipse Temurin)**, only to build or test the services outside Docker. Maven
  runs through the wrapper, so it needs no global install. The images build inside Docker.

## Quick start

From a fresh clone, in Git Bash, a Linux shell or PowerShell. Verified from a clean clone:
about 6 minutes with Docker's build cache warm. The very first run also downloads the base
images and the Maven dependencies, so allow 10–15 minutes.

```bash
# 1. Configuration. The example values are fine for local development.
#    Compose interpolates every service in every profile, so every required value must be
#    in .env even when you do not start that profile (for example GRAFANA_ADMIN_PASSWORD
#    for `monitoring`). POLICY_DB_MONITOR_PASSWORD and PAYMENT_DB_MONITOR_PASSWORD are
#    optional: without them the Postgres exporter reports pg_up = 0.
cp .env.example .env

# 2. Python environment.
uv sync

# 3. Object-store identities: one key pair per component, from the access matrix.
#    They are written to a git-ignored folder, because they hold secrets.
uv run scripts/init_storage_identities.py

# 4. Start the lake (object store and platform_meta) and the four services with their
#    databases. The first run builds the service images.
docker compose --profile lake --profile apps up -d --build --wait

# 5. Create the five buckets, and the platform_meta schema.
uv run scripts/init_object_store.py
uv run python -m ingestion.metadata migrate

# 6. Seed a history of 10,000 customers through the legacy import path, then send one
#    minute of live traffic through the APIs.
uv run python -m generator seed --size small
uv run python -m generator simulate --duration 60

# 7. Land everything in Bronze. Run it again later: it only picks up what changed.
uv run python -m ingestion.extract --all
```

Each extractor prints one JSON line per batch with its row count and files. To look at the
result:

```bash
# Batches and watermarks
docker compose exec platform-meta-db psql -U postgres -d platform_meta \
  -c "SELECT source_system, source_entity, status, row_count, window_end FROM batch_runs ORDER BY started_at"

# Realism of the generated data against its profile
uv run python -m generator report
```

The services' API docs are at `http://127.0.0.1:8081/swagger-ui.html` (customers), `:8082`
(policies), `:8083` (payments) and `:8084` (claims). Calls need the header
`Authorization: ApiKey <SIMULATOR_API_KEY from .env>`.

To try the file ingestion (M2), drop a file as the vendor would and load it:

```bash
uv run scripts/drop_external_file.py            # add --defect header to deliver a broken file
uv run python -m ingestion.external external.country_region
```

To run the streams (M4), start Kafka, Connect and the Spark stack, configure the CDC roles and
connectors, then start one streaming job at a time (each takes about 685 MiB idle and about 960–990 MiB after a micro-batch, within its 1280 MiB limit):

```bash
docker compose --profile lake --profile sources --profile apps --profile catalog --profile streaming up -d --wait
uv run python scripts/init_cdc.py
docker compose --profile lake --profile sources --profile apps --profile catalog --profile streaming --profile streaming-jobs --profile spark up -d --no-deps stream-payments-cdc
# or stream-policy-events instead of stream-payments-cdc
docker compose logs -f stream-payments-cdc-1   # one JSON line per micro-batch
docker compose stop stream-payments-cdc
```

To show the platform to someone, follow [docs/runbooks/demo.md](docs/runbooks/demo.md): `uv run scripts/demo.py prepare`
(about 8 minutes, in its own `edl-demo` project), then `uv run scripts/demo.py run --pause` (a payment from Postgres
to Gold, a stream crash and its recovery, in about 4 minutes), and `uv run scripts/demo.py down`.

To run the monitoring stack (M6; spec §12), put `GRAFANA_ADMIN_PASSWORD` in `.env` and start the `monitoring` profile:

```bash
docker compose --profile monitoring up -d --wait
# Grafana http://127.0.0.1:3001 (admin + GRAFANA_ADMIN_PASSWORD), Prometheus :9090, Alertmanager :9093
```

The Postgres exporters use a read-only `monitor` role. Fresh database volumes get it from
`infrastructure/postgres/init/01-roles.sh` when `POLICY_DB_MONITOR_PASSWORD` and
`PAYMENT_DB_MONITOR_PASSWORD` are set; on volumes from an earlier milestone create it with
`uv run python scripts/init_monitoring_roles.py`. Without these passwords the exporters still
start and report `pg_up = 0`. See [rb-monitoring.md](docs/runbooks/rb-monitoring.md).

Seven dashboards (folder **EDL**) show platform, ingestion, streaming/CDC, data quality, Spark jobs,
infrastructure and applications. Check their JSON and all panel queries with
`uv run python scripts/check_dashboards.py` while the monitoring profile is up.

Batch jobs and streams push their last-run metrics to Pushgateway from inside the Docker network
(Airflow, Spark and streaming containers set `PUSHGATEWAY_URL`). Host-side `uv run` jobs run without
it and skip the push. Pushing is best-effort: when the monitoring profile is off, jobs still run.

To run Superset on Gold (M6; `bi` profile), add the `SUPERSET_*` values to `.env` and start only `lake`, `catalog`, `query` and `bi`:

```bash
docker compose --profile lake --profile catalog --profile query --profile bi up -d --build --wait
# Superset http://127.0.0.1:8088 (admin + SUPERSET_ADMIN_PASSWORD; analyst + SUPERSET_ANALYST_PASSWORD)
```

Superset reads Gold only through Trino user `superset`. The `analyst` login is read-only for
databases and datasets and has no SQL Lab. An example dashboard (revenue and claims) is
imported at start. No Redis or Celery runs; async queries, alerts/reports and thumbnails are
off. See [rb-superset.md](docs/runbooks/rb-superset.md).

HDFS, YARN and Hive (M7; [ADR-027](docs/decisions/ADR-027-hadoop-and-hive-on-the-laptop.md)) run on the laptop
too. The Azure deployment and the 50M-row benchmark are postponed. To build Silver and Gold
on the object store and again on HDFS with Spark on YARN, and compare every table:

```bash
uv run scripts/run_hdfs.py   # own `edl-hdfs` project, removed at the end (about 15 minutes)
```

The only settings that change are `LAKE_ROOT_SILVER`, `LAKE_ROOT_GOLD`, `LAKE_ROOT_PLATFORM`
(an `hdfs://` path per layer), `HIVE_METASTORE_URI` (the HDFS lake's own metastore) and
`SPARK_MASTER=yarn`. Bronze stays in the object store. HiveServer2 (`hive` profile) reads
the same Gold tables as Trino, through the same metastore:

```bash
docker compose --profile lake --profile catalog --profile hive up -d --build --wait
docker compose --profile catalog --profile hive exec hiveserver2 edl-beeline -e "SELECT count(*) FROM gold.customer_360"
```

To stop everything, run `docker compose --profile lake --profile apps down`. Add `-v` to also delete the data. Stop the monitoring containers with `docker compose --profile monitoring stop`.

## Tests and checks

| What | Command | Needs |
|---|---|---|
| Python unit and contract tests | `uv run pytest` (run `uv sync --group spark` once to include the Spark unit tests) | nothing running; the Spark unit tests need Java 17+ and skip without PySpark |
| Lint, format, types | `uv run ruff check`, `uv run ruff format --check`, `uv run mypy` | nothing running |
| Only the S3 API outside `infrastructure/` | `uv run python scripts/check_storage_portability.py` | nothing running |
| Java build, unit and Testcontainers tests, coverage | `cd services && ./mvnw -B -ntp verify` (`mvnw.cmd` in PowerShell) | Docker |
| Services' API matches `contracts/` | `uv run python scripts/check_openapi_contracts.py` | the `verify` above |
| Grafana dashboards: JSON, datasource and every PromQL query | `uv run python scripts/check_dashboards.py` | the `monitoring` profile |
| Python integration tests: object-store conformance, roles, generator, extractors | `uv run pytest -m integration` | the quick start, steps 1–6 |
| M4 streaming checks (duplicates, order, replay, DLQ, quarantine, compaction, cutover, batch equivalence) | `uv run pytest -m integration tests/integration/streaming` | the lake, sources, apps, catalog and streaming profiles; Spark container |
| End-to-end suite: seed to Gold, Gold reconciled with the sources, DQ against the defect manifest, the Data API (`/360` p95, PII masking, audit log, contract), rerun idempotency, Superset after a fresh start, Hive against Trino on every Gold table | `uv run scripts/run_e2e.py` (add `--s3-port 19000` if port 9000 is taken) | Docker with about 3 GiB free; it creates its own `edl-e2e` project and removes it at the end (about 12 minutes) |

CI (`.github/workflows/ci.yml`) runs the first three rows on every push. On pull requests,
and when started by hand (Actions → CI → **Run workflow**), it runs everything: `verify`, the API diff, the image builds, and the integration tests
against the full stack, as in the quick start. The E2E workflow (`.github/workflows/e2e.yml`)
runs the end-to-end suite every night and when started by hand.
The HDFS comparison (`uv run scripts/run_hdfs.py`, above) is run by hand; it is not in CI.

## Repository layout

```
contracts/        data contracts (YAML) and the services' OpenAPI specs
docs/             specification, decisions (ADRs), runbooks
generator/        synthetic data: profiles, seed, traffic simulator, defect injection
infrastructure/   compose profiles, Dockerfile, database init, storage access matrix
ingestion/        batch extractors, Bronze writer, platform_meta store, contract loader
scripts/          bootstrap (init_*) and repository checks (check_*)
services/         Spring Boot services (Maven multi-module, Java 21)
tests/            unit/ (no Docker) and integration/ (running stack)
```

## Memory

Compose profiles keep the footprint small (spec §15.2). Measured in M1:

| Profile | Contents | Measured |
|---|---|---|
| `sources` | three PostgreSQL databases, MongoDB | ≈ 310 MiB idle |
| `apps` | the four services; also starts their databases | ≈ 1.05 GiB for the services |
| `lake` | SeaweedFS, `platform_meta` | ≈ 330 MiB |
| `monitoring` | Prometheus, Grafana, Alertmanager, exporters, Pushgateway | ≈ 370 MiB idle (M6; limits total 704 MiB) |
| `hadoop` | NameNode, DataNode, ResourceManager, NodeManager, the HDFS lake's metastore | ≈ 0.7 GiB idle for the four Hadoop services (M7; limits total about 4.9 GiB) |
| `hive` | HiveServer2; needs `catalog` | about 700 MiB after queries (M7; 1 GiB limit) |

Runbooks for operating the lake are in [docs/runbooks/](docs/runbooks/).
