# Runbook: structured JSON logs

The Python jobs write one JSON object per log line (spec §12.3). Each line has the same
fields, so one batch can be followed across jobs. The shared module is `ingestion/logs.py`
(standard library only).

## Fields

| Field | Meaning |
|---|---|
| `timestamp` | UTC time, ISO-8601 with `Z` |
| `level` | `INFO`, `WARNING`, `ERROR`, ... |
| `logger` | Python logger name, for example `ingestion.extract` |
| `event` | Structured event name, for example `bronze_batch`; a text log line has `message` instead |
| `pipeline` | Job and entity, for example `extract.crm.customers` |
| `batch_id` | Bronze batch id, when the line is about one batch; otherwise `null` |
| `entity` | Entity or dataset, for example `customers`; `null` when not applicable |
| `run_id` | The job's own run id (see the table below) |
| `pipeline_run_id` | The Airflow run id, or `null` on host runs and streams |
| other keys | Event fields, for example `rows`, `status`, `duration_s` |
| `exception` | Traceback text, inside the same JSON line; only on error lines |

A field that does not apply is `null`. An event line has `event` and no `message`; a text
line has `message` and no `event`. Each key appears once per line. If an event field and
the bound context share a key, the event field wins. The reserved keys `timestamp`, `level`,
`logger`, `event`, `message` and `name` always come from the formatter; an extra field with
one of those names is ignored.

Only our loggers (`ingestion.*` and `processing.*`) are at `INFO`. All other loggers
(`py4j`, `httpx`, `botocore`, ...) stay at `WARNING`. `configure()` runs only in a job's
`main()`, so importing the module changes nothing in Airflow.

## `run_id` by job

| Job | `run_id` | `pipeline_run_id` | `batch_id` |
|---|---|---|---|
| `ingestion.extract` | Airflow run id from `--pipeline-run-id`; `null` on a host run | same Airflow run id | the Bronze batch id |
| `ingestion.external` | Airflow run id from `--pipeline-run-id`; `null` on a host run | same Airflow run id | the file batch id (`checksum[:16]`) |
| `processing.silver` | the Silver run id in `silver_runs` (database `platform_meta`) | Airflow run id | `null`; the `batch_ids` field lists every batch the run read |
| `processing.gold` | Airflow run id from `--pipeline-run-id`; `null` on a host run | same Airflow run id | `null` |
| streams | the micro-batch id, same as `batch_id` | `null` | micro-batch id, `<query name>:<stream[:8]>:<epoch>`, for example `stream_payments_cdc:abcd1234:7` |
| maintenance | `null` | Airflow run id | `null` |

The DAGs give extract, Silver, Gold, external and maintenance the Airflow run id.
`backfill_entity` gives extract `backfill-<run id>` and gives Gold and Silver `<run id>`.
Those stored values did not change. To find both, search for the plain Airflow run id
(without `backfill-`): it is a substring of both.

## Where the logs are

Batch jobs do **not** run as their own containers:

- `extract` and `external` run inside an Airflow task.
- `silver`, `gold` and `maintenance` run through `docker compose exec` in `spark-runner`,
  so their output is part of the Airflow task log too.

Read their lines in the **Airflow task log** (Airflow UI, or the worker that ran the task).
A host run prints to the terminal on `stderr`.

Only the streams are containers. Read them with `docker compose logs`:

```bash
docker compose --profile streaming-jobs logs --no-color --no-log-prefix stream-payments-cdc
docker compose --profile streaming-jobs logs --no-color --no-log-prefix stream-policy-events
```

`--no-log-prefix` removes the `stream-payments-cdc-1 | ` prefix, so lines start with `{`.
Spark writes its own Java lines on the same stream. Keep only our JSON lines with `grep`:

```bash
docker compose --profile streaming-jobs logs --no-color --no-log-prefix stream-payments-cdc | grep '^{'
```

A saved Airflow task log file is JSON lines (Airflow's own fields, with our line as text
in its `event` field). `grep '^{'` is not enough there. This command prints our JSON line
from either an Airflow JSON log or a plain log file (to check live on the first run):

```bash
docker compose --profile orchestration exec -T airflow python - \
  "/opt/airflow/logs/dag_id=<dag_id>/run_id=<run_id>/task_id=<task_id>/attempt=1.log" <<'PY'
import json, sys
for line in open(sys.argv[1], encoding="utf-8"):
    try:
        outer = json.loads(line)
    except ValueError:
        outer = None
    text = outer.get("event") if isinstance(outer, dict) and isinstance(outer.get("event"), str) else line
    try:
        inner = json.loads(text)
    except ValueError:
        continue
    if isinstance(inner, dict):
        print(json.dumps(inner))
PY
```

Log streams by job:

| Job | Stream |
|---|---|
| extract, external, silver, gold, maintenance | `stderr` |
| streams | `stdout` |

Command result lines stay separate: extract prints one JSON result line per contract,
external prints one JSON line per file and a summary line, and silver, gold and maintenance
print one JSON summary line per table or dataset. They are not log lines and have no log
context fields.

## Follow one batch

1. **Extract.** Find the Bronze batch line in the extract task log:
   `{"event":"bronze_batch","batch_id":"<id>",...}`.
   Copy `batch_id` and `pipeline_run_id`.
2. **Silver.** The Silver line lists the batches it read in `batch_ids`:
   `{"event":"silver_run","batch_id":null,"batch_ids":["<id>"],"run_id":"<silver run id>"}`.
   Search the Silver task log for the batch id, or look in the database `platform_meta`:
   `SELECT run_id FROM silver_batches WHERE batch_id = '<id>';`
   Run it with `docker compose exec -T platform-meta-db psql -U postgres -d platform_meta`.
   This link is exact: extract -> Silver.
3. **Gold.** Gold reads whole Silver tables and records no batch ids, so there is **no
   exact link** from a batch to a Gold publish. A scheduled Gold run has its own Airflow
   run id, different from the Silver run's id. Find the publish by time: the next publish
   after the Silver run finished is "the next publish after it". Look in the database
   `platform_meta`:

   ```sql
   SELECT run_id, finished_at FROM silver_runs WHERE run_id = '<silver run id>';
   SELECT dataset, status, started_at FROM gold_publishes
   WHERE started_at >= '<silver finished_at>'
   ORDER BY started_at;
   ```

   Only `backfill_entity` runs extract, Silver and Gold under one Airflow run id; there,
   `gold_publishes.pipeline_run_id` matches the plain Airflow run id too. Each
   `gold_publish` event also carries `job_id`, the exact link to `gold_publishes`.
4. **Streams.** A stream micro-batch is both its batch and its run:
   `docker compose --profile streaming-jobs logs --no-color --no-log-prefix stream-payments-cdc | grep '"batch_id":"stream_payments_cdc:<stream[:8]>:<epoch>"'`.
   For `stream-policy-events`, the query name is `stream_policy_events`.

## What is never logged

The formatter scrubs messages, event fields and exception text:

- connection-string credentials (`scheme://user:password@host` -> `scheme://***@host`);
- `password=...`, `token=...`, `secret=...`, `api_key=...`, `Authorization: Bearer ...`,
  `Authorization: ApiKey ...` (the whole value after the scheme is masked);
- quoted keys in text, such as `{'password': 'x'}` or `{"secret": "x"}`;
- values of keys named `password`, `secret`, `token`, `api_key` and `email`, at any
  nesting depth;
- rejected-file reasons in the JSON log keep only `code`, `row` and `column` (the
  `message` is still on the stdout result line);
- email addresses everywhere (`***@***`);
- PostgreSQL error `DETAIL:` and `CONTEXT:` lines, which can hold row values such as
  `Key (email)=(...)`.

Raw bytes in a field are shown as `<N bytes>`, never as content.

## Known gaps (not changed)

These places can still show row values or raw exception text outside JSON log lines:

- **CLI result and error prints on `stdout`/`stderr`** are not scrubbed:
  - extract result JSON `error` field (can hold a PostgreSQL error with `DETAIL`);
  - external `reason.message` in the per-file JSON line (can hold a rejected cell value);
  - silver and gold failure JSON `error` field;
  - the `error: ...` prints in all job `main()` functions.
- **Database columns** such as `batch_runs.error`, `silver_runs.error`,
  `gold_publishes.error` and `external _rejected/*.reason.json` keep the raw error text.
- **Quarantine rows** in Silver keep the rejected record content, as designed (§8.4).
- Spark's own Java log lines are not JSON and have no context fields.

## Tests

`tests/unit/test_logs.py` covers one-line JSON, context set and restore, nested context,
exceptions, dates and Decimals, duplicate keys, field names that match `event()` parameters,
level rules, nested secret masking, `Bearer`/`ApiKey` headers, quoted keys, PostgreSQL
`DETAIL`/`CONTEXT` removal and email masking. Run with `uv run pytest tests/unit/test_logs.py`.
