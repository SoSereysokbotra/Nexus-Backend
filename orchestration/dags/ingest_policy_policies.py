"""Hourly policy policies extraction (spec §9.1)."""

from __future__ import annotations

from airflow.providers.standard.operators.bash import BashOperator

from orchestration.common import DAG_DEADLINES, EXTRACTION, extract_cmd
from orchestration.defaults import bronze_asset, make_dag

with make_dag(
    "ingest_policy_policies",
    schedule="0 * * * *",
    description="Extract changed policies into Bronze (hourly)",
    deadline=DAG_DEADLINES["ingest"],
    doc_md=(
        "Hourly incremental extraction of `policy.policies` from the policy database into Bronze. "
        "The committed batch emits `bronze/policy/policies` and triggers `build_silver`."
    ),
) as dag:
    BashOperator(
        task_id="extract_policies",
        bash_command=extract_cmd("policy.policies", pipeline_run_id="{{ run_id }}"),
        outlets=[bronze_asset("policy.policies")],
        **EXTRACTION,
    )
