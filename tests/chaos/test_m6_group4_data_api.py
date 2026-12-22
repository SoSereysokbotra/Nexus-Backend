"""Group 4 F13: Trino unavailable while the Data API is serving.

Spec §7.6 "Failure", §10.2 F13. Runs only in the disposable edl-chaos project, marked `chaos`.
The stack (tests/chaos/conftest.py) is the Group 3 batch stack with Gold ``claims_analytics``
and ``claim_outcomes`` published, then Trino and data-api-service. chaos.yml sets the API's
cache TTL to 20 s, so an answer expires during the test and the last good copy is what the
API has left while Trino is down.
"""

from __future__ import annotations

import json
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
from chaos_support import (
    GROUP4_DATA_API_PROFILES,
    REPO_ROOT,
    check_memory,
    compose,
    find_firing_alert,
    prometheus_query,
    wait_until,
)

pytestmark = pytest.mark.chaos
CHAOS_GROUP = "group4_data_api"
P = GROUP4_DATA_API_PROFILES
WARM = "/v1/claims/analytics"
COLD = "/v1/claims/analytics?policyType=AUTO"  # never asked before the outage
CACHE_TTL_S = 20  # chaos.yml: NEXUS_DATAAPI_CACHETTL
GiB = 1024**3
EVIDENCE = REPO_ROOT / "docs" / "runbooks" / "evidence" / "m6-group4"


def write_evidence(filename: str, text: str) -> Path:
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    path = EVIDENCE / filename
    path.write_text(text, encoding="utf-8")
    return path


def _get(env: dict[str, str], path: str) -> dict[str, Any]:
    url = f"http://127.0.0.1:{env.get('DATA_API_HOST_PORT', '8080')}{path}"
    headers = {"Authorization": f"ApiKey {env['ANALYST_API_KEY']}"}
    began = time.monotonic()
    response = httpx.get(url, headers=headers, timeout=60)
    body: Any
    try:
        body = response.json()
    except ValueError:
        body = response.text[:500]
    return {
        "status": response.status_code,
        "warning": response.headers.get("Warning"),
        "content_type": response.headers.get("Content-Type", ""),
        "seconds": round(time.monotonic() - began, 2),
        "body": body,
    }


def _trino(env: dict[str, str], sql: str) -> list[str]:
    """One query in the Trino container, as the Data API's own read-only user."""
    result = compose(
        *P,
        "exec",
        "-T",
        "trino",
        "trino",
        "--user",
        "data-api",
        "--output-format",
        "CSV_UNQUOTED",
        "--execute",
        sql,
        env=env,
        timeout=120,
    )
    return [line.strip() for line in result.stdout.splitlines() if line.strip()]


def _data_api_up(env: dict[str, str]) -> bool:
    series = prometheus_query(env, 'up{job="spring-boot", service="data-api-service"}')
    return bool(series) and series[0]["value"][1] == "1"


def _answer(view: dict[str, Any]) -> dict[str, Any]:
    """The data of a claims answer, without its freshness block."""
    return {"items": view["items"], "totals": view["totals"]}


def test_f13_trino_down_while_the_data_api_serves(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    started = datetime.now(UTC)

    # Trino up: a normal, fresh answer.
    warm = _get(env, WARM)
    assert warm["status"] == 200 and warm["warning"] is None, warm
    assert warm["body"]["items"] and warm["body"]["freshness"]["stale"] is False, warm
    time.sleep(CACHE_TTL_S + 5)  # the fresh copy expires; only the last good copy is left

    compose(*P, "stop", "trino", env=env, timeout=180)
    stopped_at = datetime.now(UTC)
    try:
        # The answer asked before: served from the last good copy, marked stale, same data.
        stale = _get(env, WARM)
        assert stale["status"] == 200 and stale["warning"] == "stale", stale
        assert stale["body"]["freshness"]["stale"] is True, stale["body"]["freshness"]
        assert _answer(stale["body"]) == _answer(warm["body"])

        # An answer never asked before: no copy, so 503 and no data. Never a partial answer.
        cold = _get(env, COLD)
        assert cold["status"] == 503, cold
        assert "problem+json" in cold["content_type"], cold
        assert "items" not in cold["body"], cold

        # The API itself stays up: DataApiDown must not fire.
        wait_until(lambda: _data_api_up(env), timeout=60, interval=5, message="data-api-service is not up")
        assert find_firing_alert(env, "DataApiDown") is None
        error_rate_alert = find_firing_alert(env, "ServiceErrorRateHigh", {"service": "data-api-service"})
    finally:
        compose(*P, "start", "trino", env=env, timeout=300)

    # Recovery: Trino back, the next request reads it again; no restart of the API.
    def fresh_again() -> dict[str, Any] | None:
        answer = _get(env, WARM)
        return answer if answer["status"] == 200 and answer["warning"] is None else None

    fresh = wait_until(fresh_again, timeout=600, interval=10, message="the Data API did not answer fresh again")
    recovered_at = datetime.now(UTC)
    assert _answer(fresh["body"]) == _answer(warm["body"])
    cold_after = _get(env, COLD)
    assert cold_after["status"] == 200 and cold_after["warning"] is None, cold_after

    # The fresh answer is Gold as it is: same rows, same claim count, the current snapshot.
    count, claims = _trino(env, "SELECT count(*), sum(claim_count) FROM lake.gold.claims_analytics")[0].split(",")
    snapshot = _trino(
        env,
        'SELECT CAST(snapshot_id AS varchar) FROM lake.gold."claims_analytics$snapshots" '
        "ORDER BY committed_at DESC LIMIT 1",
    )[0]
    items = fresh["body"]["items"]
    assert len(items) == int(count), (len(items), count)
    assert sum(item["claimCount"] for item in items) == int(claims)
    assert fresh["body"]["freshness"]["snapshotId"] == snapshot, (fresh["body"]["freshness"], snapshot)

    memory = check_memory("F13 after recovery")
    evidence = {
        "scenario": "F13 Trino stopped while data-api-service serves /v1/claims/analytics",
        "started_at": started.isoformat(timespec="seconds"),
        "warm_answer": {
            "status": warm["status"],
            "seconds": warm["seconds"],
            "rows": len(warm["body"]["items"]),
            "freshness": warm["body"]["freshness"],
        },
        "trino_stopped_at": stopped_at.isoformat(timespec="seconds"),
        "stale_answer": {
            "status": stale["status"],
            "warning": stale["warning"],
            "seconds": stale["seconds"],
            "same_data_as_warm": True,
            "freshness": stale["body"]["freshness"],
        },
        "cold_answer": {
            "status": cold["status"],
            "seconds": cold["seconds"],
            "content_type": cold["content_type"],
            "body": cold["body"],
        },
        "data_api_up_during_outage": True,
        "data_api_down_alert": None,
        "service_error_rate_alert": error_rate_alert and error_rate_alert["labels"],
        "recovery": {
            "fresh_answer_at": recovered_at.isoformat(timespec="seconds"),
            "seconds_after_stop": round((recovered_at - stopped_at).total_seconds()),
            "same_data_as_warm": True,
            "cold_question_now": cold_after["status"],
        },
        "gold_check_via_trino": {"rows": int(count), "claim_count": int(claims), "current_snapshot": snapshot},
        "edl_chaos_memory_gib": round(memory / GiB, 2),
    }
    write_evidence("f13-data-api-trino-down.json", json.dumps(evidence, indent=2, default=str))
