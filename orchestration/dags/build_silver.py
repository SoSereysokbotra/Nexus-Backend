"""Silver build triggered by committed Bronze assets (spec §9.1, §9.2)."""

from __future__ import annotations

from itertools import pairwise

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import ShortCircuitOperator
from airflow.sdk.definitions.asset import Asset, AssetAny

from orchestration.common import DAG_DEADLINES, DQ_GATE, SILVER_ENTITIES, SPARK_BATCH, spark_cmd
from orchestration.defaults import bronze_assets, make_dag


def any_pending_batch() -> bool:
    from orchestration.checks import silver_has_pending

    return silver_has_pending()


with make_dag(
    "build_silver",
    schedule=AssetAny(*bronze_assets()),
    description="Bronze -> Silver transform, DQ, merge and quarantine per batch-fed entity",
    deadline=DAG_DEADLINES["build_silver"],
    doc_md=(
        "Data-aware DAG: runs when any batch-fed Bronze asset is updated. Each task builds "
        "one Silver table from its pending Bronze batches (transform → DQ → merge → "
        "quarantine) in dependency order; Silver `MERGE` is idempotent and version-guarded, "
        "so a rerun or an out-of-order batch cannot change the result. A run that finds no "
        "pending batch for any entity skips the builds, because an earlier run did the work. "
        "`payment.payments` and `policy.policy_events` are loaded by the streaming jobs."
    ),
) as dag:
    pending = ShortCircuitOperator(task_id="any_pending_batch", python_callable=any_pending_batch, **DQ_GATE)
    tasks = []
    for table, _contract in SILVER_ENTITIES:
        tasks.append(
            BashOperator(
                task_id=f"build_{table}",
                bash_command=spark_cmd(
                    "processing/silver/build.py", "--tables", table, "--pipeline-run-id", "'{{ run_id }}'"
                ),
                outlets=[Asset(f"silver/{table}")],
                **SPARK_BATCH,
            )
        )
    pending >> tasks[0]
    for upstream, downstream in pairwise(tasks):
        upstream >> downstream
