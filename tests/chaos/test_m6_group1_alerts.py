"""Live alert evidence for Group 1: SourceServiceDown and DeprecatedApiVersionInUse.

Runs only in the disposable edl-chaos project, marked `chaos`. Saves plain-text evidence
(alert name, labels, active time) under docs/runbooks/evidence/m6-group1/.
"""

from __future__ import annotations

import sys
from datetime import UTC, datetime

import httpx
import pytest
from chaos_support import (
    alert_evidence_text,
    compose,
    find_firing_alert,
    run_host,
    service_running,
    service_up,
    wait_for_firing_alert,
    wait_until,
    write_evidence,
)

pytestmark = pytest.mark.chaos


def _claims_ready(env: dict[str, str]) -> bool:
    port = env.get("CLAIMS_SERVICE_HOST_PORT", "8084")
    try:
        response = httpx.get(f"http://127.0.0.1:{port}/actuator/health/readiness", timeout=5)
        return response.status_code == 200
    except Exception:  # noqa: BLE001
        return False


def test_source_service_down_alert_fires_live(chaos_env: dict[str, str]) -> None:
    services = ("customer-service", "claims-service")
    wait_until(
        lambda: all(service_up(chaos_env, service) for service in services),
        timeout=180,
        message="customer-service and claims-service must be up before the alert test",
    )

    stopped_at = datetime.now(UTC)
    try:
        compose("stop", "claims-service", env=chaos_env, timeout=60)
        wait_until(
            lambda: not service_running("claims-service"),
            timeout=60,
            message="claims-service container did not stop",
        )
        alert = wait_for_firing_alert(
            chaos_env,
            "SourceServiceDown",
            {"service": "claims-service"},
            timeout=480,
        )
        context = (
            f"claims-service stopped at {stopped_at.isoformat(timespec='seconds')} while "
            "customer-service stayed up; alert fired after its 5 min for-duration"
        )
        text = alert_evidence_text(alert, context=context)
        write_evidence("source-service-down-alert.txt", text)
        assert alert["labels"].get("severity") == "critical"
        assert alert.get("activeAt")
        print("\n[alert] SourceServiceDown fired live:\n" + text)
    finally:
        compose("start", "claims-service", env=chaos_env, timeout=60)
        wait_until(
            lambda: _claims_ready(chaos_env) and service_up(chaos_env, "claims-service"),
            timeout=240,
            message="claims-service did not come back after the alert test",
        )
        wait_until(
            lambda: find_firing_alert(chaos_env, "SourceServiceDown", {"service": "claims-service"}) is None,
            timeout=180,
            message="SourceServiceDown did not clear after claims-service restarted",
        )


def test_deprecated_api_version_in_use_alert_fires_with_v1_simulator(chaos_env: dict[str, str]) -> None:
    services = ("customer-service", "policy-service", "payment-service", "claims-service")
    wait_until(
        lambda: all(service_up(chaos_env, service) for service in services),
        timeout=180,
        message="all apps services must be up for the simulator",
    )
    preexisting = find_firing_alert(chaos_env, "DeprecatedApiVersionInUse", {"service": "customer-service"})
    assert preexisting is None, (
        "DeprecatedApiVersionInUse was already firing before the v1 simulator run; "
        "previous tests must not send v1 customer traffic"
    )

    started_at = datetime.now(UTC)
    # Longer than one 15 s scrape interval so a v1 counter rises across samples:
    # a series first scraped at its final value would give increase() = 0 (rb-api-deprecation.md).
    result = run_host(
        [
            sys.executable,
            "-m",
            "generator",
            "simulate",
            "--rate",
            "6",
            "--duration",
            "45",
            "--seed",
            "42",
        ],
        env=chaos_env,
        timeout=240,
    )
    assert result.returncode == 0, result.stdout + result.stderr[-2000:]
    assert "unexpected responses: 0" in result.stdout, result.stdout[-2000:]

    alert = wait_for_firing_alert(chaos_env, "DeprecatedApiVersionInUse", {"service": "customer-service"}, timeout=180)
    context = (
        "generator simulate (v1 customers API, the default) ran for 45 s at 6 actions/s "
        f"starting {started_at.isoformat(timespec='seconds')}; customer-service v1 traffic was served"
    )
    text = alert_evidence_text(alert, context=context)
    write_evidence("deprecated-api-version-in-use-alert.txt", text)
    assert alert["labels"].get("severity") == "info"
    assert alert.get("activeAt")
    print("\n[alert] DeprecatedApiVersionInUse fired live:\n" + text)
