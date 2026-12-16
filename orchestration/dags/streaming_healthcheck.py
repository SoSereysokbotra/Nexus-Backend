"""Every-5-min streaming health check (spec §9.1, F4, ADR-012)."""

from __future__ import annotations

from airflow.providers.standard.operators.python import PythonOperator

from orchestration.common import DAG_DEADLINES, HEALTHCHECK
from orchestration.defaults import make_dag


def healthcheck_task_wrapper():
    from orchestration.healthcheck import healthcheck_task

    return healthcheck_task()


with make_dag(
    "streaming_healthcheck",
    schedule="*/5 * * * *",
    description="Check connector state, progress and consumer lag for both streams",
    deadline=DAG_DEADLINES["streaming_healthcheck"],
    doc_md=(
        "Every 5 minutes, checks both long-lived streams (`stream_payments_cdc` and "
        "`stream_policy_events`): Debezium connector and task state, the age of the last "
        "Spark streaming checkpoint, and consumer lag (Kafka latest offsets minus the "
        "checkpointed offsets). An unhealthy stream is restarted (compose service and "
        "connector); the task fails if it is still unhealthy, which raises the "
        "StreamingStalled alert signal (F4)."
    ),
) as dag:
    PythonOperator(
        task_id="check_streams_and_restart",
        python_callable=healthcheck_task_wrapper,
        **HEALTHCHECK,
    )
