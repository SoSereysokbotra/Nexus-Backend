"""Daily lake maintenance: compaction, snapshot expiry, staging clean-up (spec §9.1)."""

from __future__ import annotations

from airflow.providers.standard.operators.bash import BashOperator

from orchestration.common import DAG_DEADLINES, MAINTENANCE, SPARK_POOL, clean_staging_cmd, spark_cmd
from orchestration.defaults import make_dag

with make_dag(
    "lake_maintenance",
    schedule="0 4 * * *",
    description="Compaction, snapshot expiry and staging clean-up for the lake",
    deadline=DAG_DEADLINES["lake_maintenance"],
    doc_md=(
        "Daily at 04:00 UTC. Compacts the append-only CDC Bronze tables and expires "
        "snapshots older than the retention window (keeping at least 7 days so the "
        "stream-epoch idempotency checks stay valid), then deletes stale `_staging/` "
        "objects left by failed batch attempts. Runs under the maintenance storage "
        "identity."
    ),
) as dag:
    BashOperator(
        task_id="compact_and_expire",
        bash_command=spark_cmd(
            "processing/streaming/maintenance.py",
            "--tables",
            "all",
            "--pipeline-run-id",
            "'{{ run_id }}'",
            role="MAINTENANCE",
        ),
        pool=SPARK_POOL,
        **MAINTENANCE,
    )
    BashOperator(
        task_id="clean_staging",
        bash_command=clean_staging_cmd(),
        **MAINTENANCE,
    )
