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

If you change `GRAFANA_ADMIN_PASSWORD` in `.env` after Grafana's first start, the stored
admin password does not change. Change it in the Grafana UI, or remove the `edl_grafana-data`
volume (see "Reset") and start Grafana again.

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

Alert rules live in `infrastructure/monitoring/prometheus/rules/` (added with the alert
step). Alertmanager's default receiver drops notifications: alerts appear in the
Alertmanager UI only. A webhook example (chat) is commented in
`infrastructure/monitoring/alertmanager/alertmanager.yml`.

Design notes for the alert step (accepted before the rules are written):

- **Off on purpose.** Profiles are often stopped on this laptop, so a plain `up == 0` alert
  would fire all the time. `SourceServiceDown` fires only when one business service is down
  and a sibling in the same `apps` profile is up (`for: 5m`). When the whole profile is off,
  no alert fires; the trade-off is that a full `apps` outage is also silent.
- **Data API.** `data-api-service` has no sibling in the `query` profile. Its alert fires when
  it is down now and it was up within the last 12 h, and the alert text says "down; it was up
  within the last 12 h". Trade-off: if the service has been down for more than 12 h without a
  break, or if monitoring starts after it went down, the condition clears and the alert does
  not fire while the problem continues.
- **Pipeline freshness.** `PipelineStale` fires only while the Airflow scheduler heartbeat
  metric exists (Airflow is the parent that says the pipelines should be running).
  `StreamingStalled` fires only while Kafka Connect or the streaming job is up. Both use
  the parent as the intent signal, like the sibling rule for the business services.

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
