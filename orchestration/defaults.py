"""Airflow-side defaults shared by the DAG files (spec §9)."""

from __future__ import annotations

import logging
from datetime import UTC, datetime, timedelta

from airflow.sdk.definitions.asset import Asset
from airflow.sdk.definitions.callback import SyncCallback
from airflow.sdk.definitions.dag import DAG
from airflow.sdk.definitions.deadline import DeadlineAlert, DeadlineReference

from orchestration.common import BRONZE_ASSETS

START_DATE = datetime(2026, 1, 1, tzinfo=UTC)
OWNER = "data-platform"
LOG = logging.getLogger("edl.orchestration")


def slow_pipeline_alert(**context) -> None:
    """Deadline callback: a DAG exceeded 2× its expected median duration (§9.3).

    Alerting is wired to Alertmanager in M6; until then the signal is a structured
    warning in the scheduler log (and the missed deadline is visible in the Airflow UI).
    """
    LOG.warning("SLOW_PIPELINE deadline missed: dag_id=%s run_id=%s", context.get("dag_id"), context.get("run_id"))


def make_dag(
    dag_id: str,
    *,
    schedule,
    description: str,
    deadline: timedelta,
    doc_md: str = "",
    params: dict | None = None,
    max_active_runs: int = 1,
) -> DAG:
    return DAG(
        dag_id,
        description=description,
        schedule=schedule,
        start_date=START_DATE,
        catchup=False,
        default_args={"owner": OWNER},
        deadline=DeadlineAlert(
            reference=DeadlineReference.DAGRUN_QUEUED_AT,
            interval=deadline,
            callback=SyncCallback(slow_pipeline_alert),
            name="slow-pipeline",
        ),
        max_active_runs=max_active_runs,
        params=params,
        tags=["edl", "m5"],
        doc_md=doc_md,
        # New DAGs start paused so turning on the stack never fires a backlog of jobs.
        # Unpause a DAG (UI or `airflow dags unpause <dag_id>`) to let its schedule run.
        is_paused_upon_creation=True,
    )


def bronze_asset(contract: str) -> Asset:
    return Asset(f"bronze/{contract.replace('.', '/')}")


def bronze_assets() -> list[Asset]:
    return [Asset(name) for name in BRONZE_ASSETS]
