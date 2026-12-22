"""Unit tests for the orchestration command builders and policy (spec §9)."""

from __future__ import annotations

import ast
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

import pytest
import yaml

from orchestration import common

REPO_ROOT = Path(__file__).resolve().parents[3]


def test_extraction_retries_and_timeout_match_spec():
    assert common.EXTRACTION["retries"] == 3
    assert common.EXTRACTION["retry_delay"] == timedelta(minutes=1)
    assert common.EXTRACTION["execution_timeout"] == timedelta(minutes=30)
    assert common.SPARK_BATCH["retries"] == 1
    assert common.SPARK_BATCH["retry_delay"] == timedelta(minutes=5)
    assert common.DQ_GATE["retries"] == 0
    assert common.PUBLISH["retries"] == 2


def test_extract_command_has_contract_and_optional_window():
    assert common.extract_cmd("crm.customers") == "cd /opt/edl && python -m ingestion.extract crm.customers"
    command = common.extract_cmd(
        "crm.customers",
        window_start="2026-12-13T00:00:00Z",
        window_end="2026-12-16T00:00:00Z",
        allow_disabled=True,
        pipeline_run_id="manual__1",
    )
    assert "--window-start 2026-12-13T00:00:00Z" in command
    assert "--window-end 2026-12-16T00:00:00Z" in command
    assert "--allow-disabled" in command
    assert '--pipeline-run-id "manual__1"' in command


def test_spark_command_uses_spark_runner_and_optional_role(monkeypatch):
    monkeypatch.delenv("COMPOSE_PROJECT_NAME", raising=False)
    command = common.spark_cmd("processing/silver/build.py", "--tables", "customers")
    assert "docker compose -p edl exec -T spark-runner" in command
    assert "/usr/local/bin/edl-spark-submit /opt/edl/processing/silver/build.py --tables customers" in command
    maintenance = common.spark_cmd("processing/streaming/maintenance.py", "--tables", "all", role="MAINTENANCE")
    assert "-e SPARK_STORAGE_ROLE=MAINTENANCE spark-runner" in maintenance


def test_compose_project_is_inherited_and_passed_explicitly(monkeypatch):
    monkeypatch.delenv("COMPOSE_PROJECT_NAME", raising=False)
    assert common.compose_project() == "edl"
    assert common.compose_cmd("exec", "-T", "spark-runner") == "docker compose -p edl exec -T spark-runner"
    monkeypatch.setenv("COMPOSE_PROJECT_NAME", "edl-chaos")
    assert common.compose_project() == "edl-chaos"
    assert "docker compose -p edl-chaos exec -T spark-runner" in common.spark_cmd("processing/silver/build.py")


def test_airflow_inherits_the_compose_project_name():
    compose = yaml.safe_load((REPO_ROOT / "infrastructure/compose/orchestration.yml").read_text(encoding="utf-8"))
    assert compose["x-airflow-env"]["COMPOSE_PROJECT_NAME"] == "${COMPOSE_PROJECT_NAME:-edl}"


def test_reconciliation_fails_instead_of_skipping_without_trino():
    assert "EDL_REQUIRE_TRINO=1 pytest" in common.reconcile_cmd()


@pytest.mark.parametrize(
    ("logical_date", "run_after", "expected"),
    [
        (datetime(2026, 12, 13, 2, tzinfo=UTC), datetime(2026, 12, 16, 9, tzinfo=UTC), "2026-12-13"),
        (None, datetime(2026, 12, 16, 9, tzinfo=UTC), "2026-12-16"),
    ],
)
def test_gold_is_published_as_of_the_logical_date(logical_date, run_after, expected):
    dag_run = SimpleNamespace(logical_date=logical_date, run_after=run_after)
    assert eval(common.RUN_DATE.strip("{} "), {"dag_run": dag_run}) == expected


def test_silver_entities_cover_bronze_assets():
    assert [table for table, _ in common.SILVER_ENTITIES] == ["country_region", "customers", "policies", "claims"]
    assert common.ENTITY_BY_CONTRACT["crm.customers"] == "customers"
    assert "bronze/crm/customers" in common.BRONZE_ASSETS
    assert "bronze/payment/payments" not in common.BRONZE_ASSETS


@pytest.mark.parametrize("contract", ["crm.customers", "policy.policies", "claims.claims", "external.country_region"])
def test_every_batch_contract_has_a_silver_table(contract):
    assert contract in common.ENTITY_BY_CONTRACT


def test_every_spark_task_runs_in_the_one_slot_pool():
    """Two Spark drivers do not fit in the spark-runner container, whichever DAGs start them."""
    policies = {name for name in ("SPARK_BATCH", "PUBLISH_BUILD") if getattr(common, name)["pool"] == common.SPARK_POOL}
    spark_tasks = 0
    for path in sorted((REPO_ROOT / "orchestration" / "dags").glob("*.py")):
        for call in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(call, ast.Call) or getattr(call.func, "id", "") != "BashOperator":
                continue
            keywords = {k.arg: k.value for k in call.keywords if k.arg}
            if getattr(getattr(keywords["bash_command"], "func", None), "id", "") != "spark_cmd":
                continue
            spark_tasks += 1
            shared = {k.value.id for k in call.keywords if k.arg is None and isinstance(k.value, ast.Name)}
            assert "pool" in keywords or shared & policies, f"{path.name}:{call.lineno} has no Spark pool"
    assert spark_tasks >= 5


def test_the_airflow_service_creates_the_spark_pool():
    compose = yaml.safe_load((REPO_ROOT / "infrastructure/compose/orchestration.yml").read_text(encoding="utf-8"))
    assert f"airflow pools set {common.SPARK_POOL} 1 " in compose["services"]["airflow"]["command"][-1]
