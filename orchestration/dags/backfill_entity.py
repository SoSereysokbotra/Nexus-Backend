"""Manual, parameterized backfill for one batch-fed entity and time window (spec §9.1, §9.4)."""

from __future__ import annotations

from datetime import UTC, datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

from orchestration.common import (
    DAG_DEADLINES,
    DQ_GATE,
    EXTRACTION,
    PUBLISH,
    PUBLISH_BUILD,
    SPARK_BATCH,
    freshness_cmd,
    gate_cmd,
    reconcile_cmd,
    spark_cmd,
)
from orchestration.defaults import make_dag


def validate_params(**context) -> dict[str, str]:
    from orchestration.checks import validate_backfill

    params = context["params"]
    result = validate_backfill(params["entity"], params["window_start"], params["window_end"])
    as_of = (params.get("as_of") or "").strip() or datetime.now(UTC).date().isoformat()
    result["as_of"] = as_of
    return result


with make_dag(
    "backfill_entity",
    schedule=None,
    description="Manual backfill: re-ingest a window, rebuild Silver, republish and reconcile Gold",
    deadline=DAG_DEADLINES["backfill_entity"],
    doc_md=(
        "Manual, parameterized DAG. Trigger it with conf/params: `entity` (a batch-fed "
        "contract, e.g. `crm.customers`), `window_start` and `window_end` (UTC ISO-8601), "
        "and optionally `as_of` (Gold as-of date, default today UTC). It re-extracts the "
        "window into Bronze (idempotent: same window → same `batch_id`), rebuilds the "
        "entity's Silver table from all Bronze batches (`--full`), republishes all Gold "
        "datasets as of `as_of` (`--full`) and runs reconciliation. Because Bronze "
        "`batch_id`s and Silver `MERGE` are deterministic/idempotent, the result equals "
        "the original run (§9.4)."
    ),
    params={
        "entity": "crm.customers",
        "window_start": "2026-12-13T00:00:00Z",
        "window_end": "2026-12-16T00:00:00Z",
        "as_of": "",
    },
) as dag:
    validate = PythonOperator(task_id="validate_params", python_callable=validate_params)

    extract = BashOperator(
        task_id="re_extract_window",
        bash_command=(
            "cd /opt/edl && python -m ingestion.extract "
            "{{ ti.xcom_pull(task_ids='validate_params')['entity'] }} "
            "--window-start {{ ti.xcom_pull(task_ids='validate_params')['window_start'] }} "
            "--window-end {{ ti.xcom_pull(task_ids='validate_params')['window_end'] }} "
            "--pipeline-run-id backfill-{{ run_id }}"
        ),
        **EXTRACTION,
    )
    rebuild = BashOperator(
        task_id="rebuild_silver",
        bash_command=spark_cmd(
            "processing/silver/build.py",
            "--tables",
            "{{ ti.xcom_pull(task_ids='validate_params')['silver_table'] }}",
            "--full",
            "--pipeline-run-id",
            "'{{ run_id }}'",
        ),
        **SPARK_BATCH,
    )
    wait = BashOperator(task_id="wait_for_silver_freshness", bash_command=freshness_cmd(), **DQ_GATE)
    gate = BashOperator(task_id="dq_gate", bash_command=gate_cmd(), **DQ_GATE)
    publish = BashOperator(
        task_id="republish_gold",
        bash_command=spark_cmd(
            "processing/gold/build.py",
            "--dataset",
            "all",
            "--as-of",
            "{{ ti.xcom_pull(task_ids='validate_params')['as_of'] }}",
            "--full",
            "--pipeline-run-id",
            "'{{ run_id }}'",
        ),
        **PUBLISH_BUILD,
    )
    reconcile = BashOperator(task_id="reconciliation_checks", bash_command=reconcile_cmd(), **PUBLISH)
    validate >> extract >> rebuild >> wait >> gate >> publish >> reconcile
