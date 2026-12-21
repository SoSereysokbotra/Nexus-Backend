"""Every-15-min sensor on the external landing zone (spec §9.1)."""

from __future__ import annotations

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk.exceptions import AirflowSkipException

from orchestration.common import DAG_DEADLINES, EXTRACTION, external_cmd
from orchestration.defaults import bronze_asset, make_dag


def detect_new_files() -> bool:
    from orchestration.checks import landing_has_files

    if not landing_has_files():
        raise AirflowSkipException("no new files in the external landing zone")
    return True


with make_dag(
    "ingest_external_files",
    schedule="*/15 * * * *",
    description="Sensor on the landing zone, then validate and land external files",
    deadline=DAG_DEADLINES["ingest"],
    doc_md=(
        "Every 15 minutes the sensor lists `landing/external/`. When a file exists, the "
        "ingestion job validates it against its file contract, deduplicates by content "
        "checksum, lands valid files in Bronze and moves originals to `_archive/` (or "
        "`_rejected/` with a reason). Emits `bronze/external/country_region`."
    ),
) as dag:
    sensor = PythonOperator(task_id="detect_new_files", python_callable=detect_new_files)
    ingest = BashOperator(
        task_id="land_external_files",
        bash_command=external_cmd(pipeline_run_id="{{ run_id }}"),
        outlets=[bronze_asset("external.country_region")],
        **EXTRACTION,
    )
    sensor >> ingest
