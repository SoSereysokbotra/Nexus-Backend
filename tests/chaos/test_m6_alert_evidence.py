"""Live evidence for four §12.2 alerts that the F1–F13 scenarios did not reach.

Spec §18 M6: every alert in §12.2 is triggered at least once by a test or a chaos scenario. This
module uses the Group 4 F13 stack (Gold, Trino, data-api-service, monitoring; see conftest.py)
and runs on its own, one alert at a time, with the real rules and thresholds:

- SchemaDriftCompatibleType: a decimal column at the source widened, then put back;
- DQErrorRateHigh: a bad Silver deploy (as in F10), then the good code again;
- ServiceErrorRateHigh: Trino stopped while a client keeps asking a question with no cached answer;
- DataApiDown: data-api-service stopped for more than 5 minutes.

    COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_alert_evidence.py
"""

from __future__ import annotations

import json
import shutil
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import batch_support as bs
import cdc_support as cdc
import httpx
import pytest
from chaos_support import (
    GROUP4_DATA_API_PROFILES,
    REPO_ROOT,
    alert_evidence_text,
    compose,
    find_firing_alert,
    wait_for_firing_alert,
    wait_until,
)

pytestmark = pytest.mark.chaos
CHAOS_GROUP = "group4_data_api"
P = GROUP4_DATA_API_PROFILES
EVIDENCE = REPO_ROOT / "docs" / "runbooks" / "evidence" / "m6-alerts"
COLD = "/v1/claims/analytics?policyType=HEALTH"


def write_evidence(filename: str, text: str) -> Path:
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    path = EVIDENCE / filename
    path.write_text(text, encoding="utf-8")
    return path


def _record(alert: dict[str, Any], filename: str, context: str, details: dict[str, Any]) -> None:
    write_evidence(f"{filename}.txt", alert_evidence_text(alert, context=context))
    write_evidence(f"{filename}.json", json.dumps(details, indent=2, default=str))


def _cleared(env: dict[str, str], name: str, labels: dict[str, str] | None = None, timeout: float = 600) -> None:
    wait_until(
        lambda: find_firing_alert(env, name, labels) is None,
        timeout=timeout,
        interval=10,
        message=f"{name} did not clear",
    )


def _data_api(env: dict[str, str], path: str) -> int:
    url = f"http://127.0.0.1:{env.get('DATA_API_HOST_PORT', '8080')}{path}"
    response = httpx.get(url, headers={"Authorization": f"ApiKey {env['ANALYST_API_KEY']}"}, timeout=30)
    return response.status_code


def test_schema_drift_compatible_type(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    started = datetime.now(UTC)
    try:
        with bs.policy_superuser(env) as conn:
            conn.execute("ALTER TABLE policies ALTER COLUMN premium_amount TYPE numeric(14,2)")
        cdc.create_policies(env, 1, first_customer=900)
        code, widened = bs.extract(env, "policy.policies")
        assert code == 0 and widened["status"] == "COMMITTED", widened
        alert = wait_for_firing_alert(env, "SchemaDriftCompatibleType", {"entity": "policies"}, timeout=300)
    finally:
        with bs.policy_superuser(env) as conn:
            conn.execute("ALTER TABLE policies ALTER COLUMN premium_amount TYPE numeric(12,2)")
    code, restored = bs.extract(env, "policy.policies")
    assert code == 0 and restored["status"] in ("COMMITTED", "SKIPPED"), restored
    _cleared(env, "SchemaDriftCompatibleType", {"entity": "policies"}, timeout=300)
    _record(
        alert,
        "schema-drift-compatible-type-alert",
        "M6 alert evidence: policies.premium_amount numeric(12,2) -> numeric(14,2) at the source (edl-chaos)",
        {
            "started_at": started.isoformat(timespec="seconds"),
            "change": "ALTER COLUMN premium_amount TYPE numeric(14,2), then back to numeric(12,2)",
            "extraction_while_widened": {k: widened[k] for k in ("batch_id", "status", "rows")},
            "alert": alert["labels"],
            "cleared_after_restore": True,
        },
    )


def test_dq_error_rate_high(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    started = datetime.now(UTC)
    workdir = Path(tempfile.mkdtemp(prefix="edl-chaos-dq-"))
    try:
        mount = [(bs.bad_policies_specs(workdir).as_posix(), "/opt/edl/processing/silver/specs.py")]
        code, lines, err = bs.silver_build(env, P, "policies", full=True, mounts=mount)
        assert code == 0, err
        bad = lines[-1]
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    assert bad["error_rate"] > 0.05, bad
    alert = wait_for_firing_alert(env, "DQErrorRateHigh", {"entity": "policies"}, timeout=300)
    code, lines, err = bs.silver_build(env, P, "policies", full=True)
    assert code == 0 and lines[-1]["error_rate"] <= 0.05, (lines, err)
    _cleared(env, "DQErrorRateHigh", {"entity": "policies"}, timeout=300)
    _record(
        alert,
        "dq-error-rate-high-alert",
        "M6 alert evidence: a bad Silver deploy lower-cases policies.status (edl-chaos)",
        {
            "started_at": started.isoformat(timespec="seconds"),
            "bad_run": {k: bad.get(k) for k in ("run_id", "rows_read", "rows_quarantined", "error_rate")},
            "alert": alert["labels"],
            "good_run_error_rate": lines[-1]["error_rate"],
            "cleared_after_the_good_run": True,
        },
    )


def test_service_error_rate_high(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    started = datetime.now(UTC)
    statuses: dict[int, int] = {}
    labels = {"service": "data-api-service"}
    compose(*P, "stop", "trino", env=env, timeout=180)
    try:
        deadline = time.monotonic() + 720
        alert = None
        while alert is None:
            if time.monotonic() > deadline:
                raise AssertionError(f"ServiceErrorRateHigh did not fire; statuses {statuses}")
            status = _data_api(env, COLD)
            statuses[status] = statuses.get(status, 0) + 1
            alert = find_firing_alert(env, "ServiceErrorRateHigh", labels)
            time.sleep(2)
    finally:
        compose(*P, "start", "trino", env=env, timeout=300)
    assert statuses.get(503, 0) > 0, statuses
    wait_until(lambda: _data_api(env, COLD) == 200, timeout=600, interval=10, message="no 200 after Trino started")
    _record(
        alert,
        "service-error-rate-high-alert",
        "M6 alert evidence: Trino stopped while a client asked an uncached Data API question every 2 s (edl-chaos)",
        {
            "started_at": started.isoformat(timespec="seconds"),
            "fired_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "requests_by_status": statuses,
            "alert": alert["labels"],
            "answers_200_after_trino_started": True,
        },
    )


def test_data_api_down(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    started = datetime.now(UTC)
    compose(*P, "stop", "data-api-service", env=env, timeout=180)
    try:
        alert = wait_for_firing_alert(env, "DataApiDown", timeout=720)
    finally:
        compose(*P, "start", "data-api-service", env=env, timeout=300)
    wait_until(lambda: _data_api(env, "/v1/claims/analytics") == 200, timeout=300, interval=10, message="API not back")
    _cleared(env, "DataApiDown", timeout=300)
    _record(
        alert,
        "data-api-down-alert",
        "M6 alert evidence: data-api-service stopped for more than 5 minutes (edl-chaos)",
        {
            "started_at": started.isoformat(timespec="seconds"),
            "alert": alert["labels"],
            "answers_200_after_start": True,
            "cleared_after_start": True,
        },
    )
