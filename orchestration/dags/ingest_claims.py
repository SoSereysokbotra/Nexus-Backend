"""Hourly claims extraction through the Claims API (spec §9.1)."""

from __future__ import annotations

from airflow.providers.standard.operators.bash import BashOperator

from orchestration.common import DAG_DEADLINES, EXTRACTION, extract_cmd
from orchestration.defaults import bronze_asset, make_dag

with make_dag(
    "ingest_claims",
    schedule="0 * * * *",
    description="Extract changed claims through the Claims API into Bronze (hourly)",
    deadline=DAG_DEADLINES["ingest"],
    doc_md=(
        "Hourly incremental extraction of `claims.claims` through the paginated, rate-limited "
        "Claims API (`CLAIMS_SOURCE=api`). The extractor resumes from its stored cursor after "
        "a failure (F11) and emits `bronze/claims/claims` on commit."
    ),
) as dag:
    BashOperator(
        task_id="extract_claims",
        bash_command=extract_cmd("claims.claims", pipeline_run_id="{{ run_id }}"),
        outlets=[bronze_asset("claims.claims")],
        **EXTRACTION,
    )
