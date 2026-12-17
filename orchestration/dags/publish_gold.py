"""Daily Gold publish: freshness → DQ gate → build/publish → reconciliation (spec §9.1, §9.2)."""

from __future__ import annotations

from airflow.providers.standard.operators.bash import BashOperator

from orchestration.common import (
    DAG_DEADLINES,
    DQ_GATE,
    FRESHNESS,
    PUBLISH,
    PUBLISH_BUILD,
    RUN_DATE,
    freshness_cmd,
    gate_cmd,
    reconcile_cmd,
    spark_cmd,
)
from orchestration.defaults import make_dag

with make_dag(
    "publish_gold",
    schedule="0 2 * * *",
    description="Daily Gold publish after Silver freshness and the DQ gate",
    deadline=DAG_DEADLINES["publish_gold"],
    doc_md=(
        "Daily at 02:00 UTC. It refuses to publish on stale Silver (every Gold input's "
        "latest COMMITTED Silver run must be within the freshness SLA), then applies the "
        "§8.5 DQ gate, publishes all Gold datasets as of the run's logical date in one Iceberg commit each (the gate "
        "is enforced again inside the job, so a blocked dataset keeps its previous "
        "snapshot), and finally runs the Gold reconciliation suite against the source "
        "databases through Trino."
    ),
) as dag:
    wait = BashOperator(
        task_id="wait_for_silver_freshness",
        bash_command=freshness_cmd(),
        **FRESHNESS,
    )
    gate = BashOperator(
        task_id="dq_gate",
        bash_command=gate_cmd(),
        **DQ_GATE,
    )
    build = BashOperator(
        task_id="build_and_publish_gold",
        bash_command=spark_cmd(
            "processing/gold/build.py",
            "--dataset",
            "all",
            "--as-of",
            f"'{RUN_DATE}'",
            "--pipeline-run-id",
            "'{{ run_id }}'",
        ),
        **PUBLISH_BUILD,
    )
    reconcile = BashOperator(
        task_id="reconciliation_checks",
        bash_command=reconcile_cmd(),
        **PUBLISH,
    )
    wait >> gate >> build >> reconcile
