# Runbook: monitoring stack

Prometheus, Grafana, Alertmanager, the exporters and Pushgateway run in the `monitoring`
profile (spec §12, §15.2). Config lives in `infrastructure/monitoring/`; containers are in
`infrastructure/compose/monitoring.yml`.

## What runs where

| Service | Purpose | Exposed |
|---|---|---|
| `grafana` | Dashboards, provisioned as code from `infrastructure/monitoring/grafana/` | `http://127.0.0.1:3001` |
| `prometheus` | Metrics scraping and alert rules | `http://127.0.0.1:9090` |
| `alertmanager` | Alert routing (UI shows all alerts; default receiver drops notifications) | `http://127.0.0.1:9093` |
| `postgres-exporter-policy`, `postgres-exporter-payment` | Replication slots, WAL and database metrics (`policy_db`, `payment_db`) | Docker network only, :9187 |
| `kafka-exporter` | Kafka consumer-group lag | Docker network only, :9308 |
| `statsd-exporter` | Airflow StatsD metrics → Prometheus | Docker network only, :9102 (UDP/TCP 9125 in) |
| `pushgateway` | Last-run metrics pushed by batch jobs | Docker network only, :9091 |

Only the three UIs publish host ports, and only on `127.0.0.1`. The exporters and
Pushgateway stay inside the Docker network; Prometheus scrapes them.

Memory limits: Prometheus 224 MiB, Grafana 288 MiB, Alertmanager 64 MiB, postgres exporters
24 MiB each, kafka-exporter 32 MiB, statsd-exporter 24 MiB, Pushgateway 24 MiB (total
704 MiB). Grafana runs with `GOMEMLIMIT=230MiB` and plugin preinstall disabled.

## Setup

### Required and optional `.env` values

Compose interpolates every service in every profile, even inactive ones. A missing required
value stops **any** `docker compose` command with an error like:

```
required variable GRAFANA_ADMIN_PASSWORD is missing a value: set it in .env (copy .env.example)
```

`.env` values for monitoring:

- `GRAFANA_ADMIN_PASSWORD` — **required**; Grafana `admin` password.
- `POLICY_DB_MONITOR_PASSWORD`, `PAYMENT_DB_MONITOR_PASSWORD` — **optional**; passwords of the
  read-only `monitor` Postgres role used by the two Postgres exporters. Without them the
  exporter still starts and shows `pg_up = 0`; the core profiles keep working.

`.env.example` has placeholders for all three. Never commit `.env`.

### Monitoring database role

The `monitor` role has `pg_monitor` (read statistics views) and default read-only
transactions. It is created in `policy_db` and `payment_db` in two ways:

- **Fresh volumes:** `infrastructure/postgres/init/01-roles.sh` creates it from
  `EDL_MONITOR_PASSWORD` when the container initialises an empty volume.
- **Existing volumes** (from an earlier milestone, or after changing the password in
  `.env`): run the idempotent script while the databases are up:

  ```bash
  docker compose --profile sources up -d --wait
  uv run python scripts/init_monitoring_roles.py
  ```

  It prints one line per database and leaves other roles untouched.

### Start and stop

```bash
docker compose --profile monitoring up -d --wait
docker compose --profile monitoring stop
```

The monitoring profile does not start databases, Kafka or Airflow. Targets for profiles
that are off show as down in Prometheus; this is expected on this laptop (see "Check
targets").

Grafana reads `GRAFANA_ADMIN_PASSWORD` only when its volume (`edl_grafana-data`) is first
created. If you change it in `.env` later, the stored admin password does not change. Reset it
in the running container:

```bash
docker compose --profile monitoring exec -T grafana sh -c 'grafana cli admin reset-admin-password "$GF_SECURITY_ADMIN_PASSWORD"'
```

Or remove the `edl_grafana-data` volume (see "Reset") and start Grafana again.

## Check targets

Open `http://127.0.0.1:9090/targets`, or query the API:

```bash
curl -s http://127.0.0.1:9090/api/v1/targets \
  | python -c "import sys,json; [print(t['labels'].get('job'), t['labels'].get('instance'), t['health']) for t in json.load(sys.stdin)['data']['activeTargets']]"
```

Expected down targets when the related profile is off:

- `spring-boot` `data-api-service:8080` — `query` profile is off.
- `kafka-exporter:9308` — the `streaming` profile is off. The exporter waits quietly for
  the `kafka` DNS name, so it does not restart in a loop.
- `spring-boot` services — the `apps` profile is off.
- `postgres-exporter` targets stay up, but `pg_up` is 0 while the source databases are off, or
  when the optional monitor password is not set in `.env`.

## Alerts

The alert rules are in `infrastructure/monitoring/prometheus/rules/edl-alerts.yml`, mounted
read-only at `/etc/prometheus/rules` (`rule_files: /etc/prometheus/rules/*.yml` in `prometheus.yml`).
Alertmanager's default receiver drops notifications: alerts appear in the Alertmanager UI only.
A webhook example (chat) is commented in
`infrastructure/monitoring/alertmanager/alertmanager.yml`. Alert state is not saved: a
Prometheus restart clears pending and firing alerts until the condition is met again.

The rules are covered by unit tests in
`infrastructure/monitoring/prometheus/tests/edl-alerts.test.yml`. Run the checks with the pinned
images (no host tools needed):

```bash
MSYS_NO_PATHCONV=1 docker run --rm --entrypoint promtool \
  -v "$PWD/infrastructure/monitoring/prometheus:/p:ro" prom/prometheus:v3.17.0 \
  check rules /p/rules/edl-alerts.yml
MSYS_NO_PATHCONV=1 docker run --rm --entrypoint promtool \
  -v "$PWD/infrastructure/monitoring/prometheus:/p:ro" prom/prometheus:v3.17.0 \
  test rules /p/tests/edl-alerts.test.yml
MSYS_NO_PATHCONV=1 docker run --rm --entrypoint amtool \
  -v "$PWD/infrastructure/monitoring/alertmanager:/a:ro" prom/alertmanager:v0.35.1 \
  check-config /a/alertmanager.yml
```

| Alert | Severity | Fires when | First steps |
|---|---|---|---|
| `PipelineStale` | critical | Airflow is running and the last success of a pipeline is older than 2× its schedule: hourly `extract.*` / `silver.*` > 2 h, `external.*` > 30 min, daily `gold.*` / `maintenance.*` > 48 h. `stream.*` is excluded | Open the Airflow UI, find the failed or missing DAG run, read the task log; fix the cause and clear the task (`rb-batch-failure.md`). |
| `PipelineSlow` | warning | The last run took more than 2× its 7-day median duration. Silent until the metric has 7 days of history | Compare the task duration in Airflow with earlier runs; check Spark or container CPU/memory if it stays slow. |
| `ConsumerLagHigh` | warning | A stream's own Kafka lag (`edl_stream_lag_events`) is over 10000 events for 5 min, while its last progress report is under 5 min old | Check the stream job log for micro-batches (`docker compose logs stream-payments-cdc`); check Kafka and Connect are healthy (`rb-streaming-restart.md`). |
| `StreamingStalled` | critical | A stream has reported no progress for over 5 min for 5 min, while Kafka is up (`kafka_brokers > 0`) | Check Kafka is up, then check the stream job is running and its log has `stream_micro_batch` lines; restart it if stopped or stuck (`rb-streaming-restart.md`). |
| `ReplicationSlotWALHigh` | critical | A Postgres replication slot retains more than 1 GB of WAL for 5 min | Check Kafka Connect and the Debezium connector (`curl http://127.0.0.1:8086/connectors/payments-cdc/status`); a stopped slot keeps all WAL. Restart it (`rb-streaming-restart.md`). |
| `DQErrorRateHigh` | critical | Error-severity DQ rejection rate per entity is over 5% in the last pushed batch, and that entity's DQ push is under 2 h old | Find the failing rule in Prometheus (`edl_dq_records_last_run{severity="error",outcome="failed"} > 0`) or `platform_meta.dq_results`; inspect `silver.quarantine_<entity>` rows (`rb-batch-failure.md`). |
| `SourceServiceDown` | critical | One business service is down for 5 min while a sibling in `apps` is up | Check the container and its log (`docker compose ps`, `docker compose logs <service>`); restart it (`docker compose --profile apps up -d --wait <service>`); check its database is healthy. |
| `DataApiDown` | critical | `data-api-service` is down now for 5 min, and it was up within the last 12 h | Check the `data-api-service` and Trino containers; start `docker compose --profile query up -d --wait`; check logs and `/actuator/health/readiness`. |
| `ServiceErrorRateHigh` | warning | A Spring Boot service has a 5xx share over 5% for 5 min (the service must be up and have traffic) | Read the service log for exceptions; check its database and Trino (for the Data API); check whether the chaos profile is active. |
| `JvmMemoryHigh` | warning | Heap usage of a Spring Boot service is over 90% of the max for 10 min | Check `docker stats`, the service log and recent load; restart the service only if it is stuck. |

### Guards and trade-offs

- **Off on purpose.** Profiles are often stopped on this laptop, so a plain `up == 0` alert
  would fire all the time. `SourceServiceDown` fires only when one business service is down
  and a sibling in the same `apps` profile is up (`for: 5m`, not 2 min: startup on the 6 GiB
  laptop can take longer). When the whole profile is off, no alert fires; the trade-off is
  that a full `apps` outage is also silent.
- **Data API.** `data-api-service` has no sibling in the `query` profile, so it has its own
  `DataApiDown` alert: it fires when the service is down now and it was up within the last
  12 h, and the alert text says "down; it was up within the last 12 h". Trade-off: if the
  service has been down for more than 12 h without a break, or monitoring starts after it went
  down, the condition clears and the alert does not fire while the problem continues.
- **Pipeline freshness.** `PipelineStale` fires only while Airflow is running. statsd-exporter
  has no time-to-live, so the old `airflow_scheduler_heartbeat` value stays after Airflow
  stops; an "exists" check is not valid. The guard is
  `increase(airflow_scheduler_heartbeat[5m]) > 0`: the counter must have moved in the last
  5 min. `StreamingStalled` fires only while Kafka is up (`kafka_brokers > 0`, which means
  the `streaming` profile is on). kafka-exporter tells that the broker is up, not that Kafka
  Connect is up.
- **Kafka lag.** The Spark streams set no Kafka consumer group and commit no offsets, so
  kafka-exporter has no `kafka_consumergroup_lag` series for them (checked live).
  `ConsumerLagHigh` uses `edl_stream_lag_events` (the stream's own `maxOffsetsBehindLatest`),
  guarded by a recent `edl_stream_last_progress_timestamp` (< 5 min) so a stopped stream's
  old value does not alert.
- **Data quality.** `edl_dq_records_last_run` carries a `severity` label (`error` or `warn`,
  from the rule file; a rule with no severity is reported as `warn`). `DQErrorRateHigh`
  counts error-severity rules only, per entity, and is guarded by `push_time_seconds` under
  2 h for that entity, because Pushgateway keeps old values.
- **Pipeline slow.** `PipelineSlow` compares the last-run gauge with
  `quantile_over_time(0.5, ... [7d])`. It is a time-weighted approximation, because the gauge
  holds only the last value between runs, and it stays silent for the first 7 days (guarded by
  the series existing 7 days ago). A Pushgateway restart clears the series and starts the
  7 days again.

### Gaps (not built yet)

These alerts from spec §12.2 do not have a real metric yet and have no rule. Each lists the
smallest fix:

- **`StorageHigh`** (usage > 80%): there is no object-storage capacity metric; SeaweedFS
  `/metrics` is not scraped. Smallest fix: add a scrape job for SeaweedFS metrics, or push a
  bucket-size gauge from maintenance.
- **`OrphansAging`** (orphans older than 24 h > 0): there is no orphan-age metric. Smallest
  fix: push `edl_orphans_older_than_24h{entity}` in the Silver loader and the stream jobs.
- **`DataApiLatencyHigh`** (p95 > 2 s): Micrometer exports `http_server_requests_seconds`
  count, sum and max only, not histogram buckets, so `http_server_requests_seconds_bucket`
  does not exist (checked live). Smallest fix: set
  `management.metrics.distribution.percentiles-histogram.http.server.requests=true` (or SLO
  buckets) in `data-api-service`'s `application.yml` and rebuild its image; the rule in the
  plan then works on `uri="/v1/customers/{id}/360"`.
- **Readiness down while running:** Prometheus scrapes only `up` (the scrape target), so a
  service that runs but reports Actuator readiness DOWN is not detected. Smallest fix: export
  a Micrometer gauge from `ApplicationAvailability` in `services/common`.

## Pushgateway metrics

Batch jobs and streaming jobs push their last-run metrics from inside the Docker network to
`pushgateway:9091`; the containers get `PUSHGATEWAY_URL` from their compose files. Host-side
`uv run` jobs have no `PUSHGATEWAY_URL` and skip the push. A push never fails a job: it has a
2 s timeout, and after a failure the job skips pushes for 3 minutes and logs one warning.
Airflow, Spark and the streaming containers set `dns_opt: ["timeout:1", "attempts:1"]`, so a
stopped `pushgateway` name is rejected quickly instead of after 7 s.

Each job pushes under its own stable grouping key (`job`, plus `pipeline`, `source`,
`entity` or `stream`); no label uses a `batch_id` or `run_id`. A push replaces its own group,
so the value shown is always the last run of that job, not another job's value. Streaming
pushes replace the same group after every micro-batch.

Because Pushgateway keeps the last value after a job exits, batch jobs push last-run gauges
(records, bytes, duration, last success time), not cumulative counters. Freshness alerts use
`edl_pipeline_last_success_timestamp`, so a failed run lets the age grow instead of looking
like success.

After editing `alertmanager.yml`, reload Alertmanager:

```bash
docker compose --profile monitoring exec alertmanager wget -qO- --post-data='' http://127.0.0.1:9093/-/reload
```

Prometheus reads its config at start: restart it after changing `prometheus.yml` or rules:

```bash
docker compose --profile monitoring restart prometheus
```

## Memory and disk

- Prometheus keeps **7 days** of data (`--storage.tsdb.retention.time=7d`); disk use stays
  bounded inside the `edl_prometheus-data` volume.
- Pushgateway has no volume: a restart clears pushed metrics. Batch jobs push again on
  their next run, and alerts use timestamps, so a cleared value does not look like success.

## Reset

Stop the stack first, then remove only the volume you want to clear:

```bash
docker compose --profile monitoring stop
docker volume rm edl_grafana-data     # dashboards are provisioned again; admin user is recreated
docker volume rm edl_prometheus-data  # loses all history
docker volume rm edl_alertmanager-data
```

Do not use `docker compose --profile monitoring down -v`: `down -v` removes the project's
other named volumes too, including the source databases.
