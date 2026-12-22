"""Command builders and retry/timeout policy shared by the DAGs (spec §9.3).

Only the standard library lives here, so the DAG logic can be unit-tested on the host
without Airflow installed. Airflow-specific helpers are in ``orchestration.defaults``.
"""

from __future__ import annotations

import os
from datetime import timedelta

REPO = "/opt/edl"
DEFAULT_COMPOSE_PROJECT = "edl"
# The Compose project every nested command acts on. Airflow sets COMPOSE_PROJECT_NAME from the
# host project (infrastructure/compose/orchestration.yml); chaos runs must use edl-chaos.
COMPOSE_PROJECT_ENV = "COMPOSE_PROJECT_NAME"
SPARK_RUNNER = "spark-runner"
SPARK_SUBMIT = "/usr/local/bin/edl-spark-submit"
# Every Spark job starts its driver in the one spark-runner container, whose memory holds a single
# driver. The Airflow pool of this name has one slot, so jobs of different DAGs queue instead of
# overlapping. The airflow service creates it at start-up (orchestration.yml).
SPARK_POOL = "spark"

# §9.3: retries, backoff and timeouts per task type.
EXTRACTION = {
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=30),
}
SPARK_BATCH = {
    "pool": SPARK_POOL,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=60),
}
FRESHNESS = {
    "retries": 3,
    "retry_delay": timedelta(minutes=1),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(minutes=10),
}
DQ_GATE = {
    "retries": 0,
    "execution_timeout": timedelta(minutes=10),
}
PUBLISH = {
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
    "execution_timeout": timedelta(minutes=15),
}
PUBLISH_BUILD = {
    "pool": SPARK_POOL,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=60),
}
MAINTENANCE = {
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "execution_timeout": timedelta(minutes=60),
}
HEALTHCHECK = {
    "retries": 0,
    "execution_timeout": timedelta(minutes=4),
}

# Duration expectations: exceeding 2× the expected median raises a slow-pipeline alert
# (Airflow Deadline Alert, §9.3). The values are generous ceilings for the reference laptop.
DAG_DEADLINES = {
    "ingest": timedelta(minutes=10),
    "build_silver": timedelta(minutes=30),
    "publish_gold": timedelta(minutes=60),
    "lake_maintenance": timedelta(minutes=60),
    "streaming_healthcheck": timedelta(minutes=5),
    "backfill_entity": timedelta(minutes=120),
}

# The batch-fed Silver entities and their source contracts, in Silver build order.
# payment.payments and policy.policy_events are owned by the streaming jobs (ADR-005).
SILVER_ENTITIES: tuple[tuple[str, str], ...] = (
    ("country_region", "external.country_region"),
    ("customers", "crm.customers"),
    ("policies", "policy.policies"),
    ("claims", "claims.claims"),
)
# The day a scheduled Gold publish answers for: the run's logical date, so a rerun or a backfill
# of an earlier day publishes that day and not today. A manual trigger may have no logical date.
RUN_DATE = "{{ (dag_run.logical_date or dag_run.run_after).strftime('%Y-%m-%d') }}"
ENTITY_BY_CONTRACT = {contract: table for table, contract in SILVER_ENTITIES}

# Asset names emitted by ingestion when a Bronze batch commits.
BRONZE_ASSETS: tuple[str, ...] = tuple(f"bronze/{contract.replace('.', '/')}" for _, contract in SILVER_ENTITIES)


def extract_cmd(
    contract: str,
    *,
    window_start: str | None = None,
    window_end: str | None = None,
    allow_disabled: bool = False,
    pipeline_run_id: str | None = None,
) -> str:
    """Run one extractor (extract → land Bronze → register batch; all in one process)."""
    parts = ["cd", REPO, "&&", "python", "-m", "ingestion.extract", contract]
    if pipeline_run_id is not None:
        parts += ["--pipeline-run-id", f'"{pipeline_run_id}"']
    if window_start and window_end:
        parts += ["--window-start", window_start, "--window-end", window_end]
    if allow_disabled:
        parts.append("--allow-disabled")
    return " ".join(parts)


def external_cmd(*, pipeline_run_id: str | None = None) -> str:
    command = f"cd {REPO} && python -m ingestion.external --all"
    if pipeline_run_id is not None:
        command += f' --pipeline-run-id "{pipeline_run_id}"'
    return command


def compose_project() -> str:
    """The Compose project name for nested commands; defaults to edl."""
    return os.environ.get(COMPOSE_PROJECT_ENV, "").strip() or DEFAULT_COMPOSE_PROJECT


def compose_cmd(*args: str) -> str:
    """A host Compose command with an explicit project, so it can never act on another stack."""
    return "docker compose -p " + compose_project() + " " + " ".join(args)


def spark_cmd(script: str, *args: str, role: str | None = None) -> str:
    """Run a Spark job in the long-lived spark-runner container (see spark.yml)."""
    role_flag = f"-e SPARK_STORAGE_ROLE={role} " if role else ""
    tail = " ".join(args)
    return f"cd {REPO} && {compose_cmd('exec', '-T')} {role_flag}{SPARK_RUNNER} {SPARK_SUBMIT} {REPO}/{script}" + (
        f" {tail}" if tail else ""
    )


def freshness_cmd() -> str:
    return f"cd {REPO} && python -m orchestration.checks freshness"


def gate_cmd() -> str:
    return f"cd {REPO} && python -m orchestration.checks gate"


def reconcile_cmd() -> str:
    """Run the reconciliation suite; without Trino it must fail, not skip and report success."""
    suite = "tests/integration/gold/test_reconciliation.py"
    return f"cd {REPO} && EDL_REQUIRE_TRINO=1 pytest -p no:cacheprovider -m integration -q {suite}"


def clean_staging_cmd() -> str:
    return f"cd {REPO} && python -m orchestration.checks clean-staging"


def backfill_validate_cmd(entity: str, start: str, end: str) -> str:
    return (
        f"cd {REPO} && python -m orchestration.checks validate-backfill --entity {entity} --start {start} --end {end}"
    )
