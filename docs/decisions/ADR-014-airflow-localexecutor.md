# ADR-014: Airflow with the LocalExecutor in development

| | |
|---|---|
| **Status** | Accepted (2026-12-17) |
| **Date** | 2026-12-16 |
| **Decided by** | Project owner (M5 review), from the observations of the M5 build |
| **Related** | [ADR-012](ADR-012-streaming-as-supervised-service.md) (streams are supervised, not hosted) |
| **Spec references** | §9, §15.2 of the [technical specification](../architecture/technical-specification.md) |

## Context

The platform has nine DAGs and one machine. The heavy work (Spark) does not run in Airflow: a
task is a Python extractor or a `docker compose exec` into the long-lived `spark-runner`
container. Airflow's share of the reference VM (4 CPUs, 6 GiB) has to be small, and the
scheduling behaviour has to be the real one: retries, backoff, data-aware triggers and
backfills.

## Decision

1. **Airflow 3.4.1** with the **LocalExecutor**, on its own PostgreSQL database.
2. One container runs `airflow standalone` (API server, scheduler, DAG processor, triggerer),
   limited to 1.5 GiB, with `parallelism` 4 and one active run per DAG.
3. The UI and API are published on 127.0.0.1 only, with the generated `admin` password of the
   SimpleAuthManager.
4. This covers **development only**. Production would run the components separately, with a
   real auth manager and an executor chosen for the load.

## Consequences

**Positive**
- Two containers instead of five or more: no Redis or RabbitMQ, and no worker fleet.
- The DAG files do not depend on the executor, so moving to Celery or Kubernetes later is
  configuration, not a rewrite.

**Negative / risks**
- Tasks die with the container, and one container is a single point of failure. Deterministic
  batches and atomic commits make a rerun safe (§10.1).
- The limit is tight: measured between 0.75 GiB idle and 1.3 GiB with tasks running.
- `airflow standalone` is meant for development and must not be taken to production.
- `build_silver` starts once per Bronze asset event, so three extractions in the same minute give
  three runs. A run that finds no pending batch skips its Spark jobs.
- `parallelism` limits tasks, not memory. Every Spark job starts its driver in the one
  `spark-runner` container, which has room for a single driver, so jobs of different DAGs must not
  overlap. The Spark tasks therefore share an Airflow pool, `spark`, with one slot. The pool lives in
  Airflow's database; the container's start command creates it.

## Verification

On 2026-12-16, with runs created by the scheduler (not `airflow dags test`):

- Retries follow §9.3: with `crm-db` stopped, `extract_customers` made 4 attempts, with growing
  pauses between them, and then failed
  ([rb-source-down.md](../runbooks/rb-source-down.md)).
- Isolation: in the same minutes `ingest_claims` succeeded and its asset triggered
  `build_silver`, which also succeeded.
- `airflow backfill create` produced runs from each DAG's own schedule, with their logical
  dates (§18, M5).
- The `spark` pool: added after jobs of two DAGs overlapped at 14:00Z and the Docker engine ran out
  of memory. In the three-day run that followed, 18 Spark jobs went through it and none overlapped.

## Alternatives considered

| Option | Why not chosen |
|---|---|
| CeleryExecutor | Needs a broker and workers: more memory and moving parts, with no benefit on one machine |
| KubernetesExecutor | Needs a cluster; a pod per task is the right isolation in production, not on a laptop |
| SequentialExecutor / SQLite | One task at a time, so it cannot show that one failed source leaves the others running |
