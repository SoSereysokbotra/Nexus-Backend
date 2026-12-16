"""Hourly CRM customers extraction (spec §9.1)."""

from __future__ import annotations

from airflow.providers.standard.operators.bash import BashOperator

from orchestration.common import DAG_DEADLINES, EXTRACTION, extract_cmd
from orchestration.defaults import bronze_asset, make_dag

with make_dag(
    "ingest_crm_customers",
    schedule="0 * * * *",
    description="Extract changed CRM customers into Bronze (hourly)",
    deadline=DAG_DEADLINES["ingest"],
    doc_md=(
        "Hourly incremental extraction of `crm.customers` from the CRM database into Bronze. "
        "Extraction, Bronze landing and batch registration commit atomically in one task; "
        "the committed Bronze batch emits the `bronze/crm/customers` asset, which triggers "
        "`build_silver` (spec §9.1, §9.2). Retries: 3, exponential backoff, 30 min timeout."
    ),
) as dag:
    BashOperator(
        task_id="extract_customers",
        bash_command=extract_cmd("crm.customers", pipeline_run_id="{{ run_id }}"),
        outlets=[bronze_asset("crm.customers")],
        **EXTRACTION,
    )
