"""The running Data API against its contract (spec §7.6, §14 "Contract").

Every answer is validated against its schema in ``contracts/data-api/data-api-v1.yaml``,
values and formats included; ``ContractShapeTest`` in the service only checks field names.

Needs the `query`, `catalog` and `lake` profiles up, Gold published, and the API keys in
``.env``:

    docker compose --profile query --profile catalog --profile lake up -d --wait
    uv run pytest -m integration tests/integration/data_api
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import httpx
import pytest
import yaml
from dotenv import dotenv_values
from jsonschema import Draft202012Validator, FormatChecker

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[3]
CONTRACT = REPO_ROOT / "contracts" / "data-api" / "data-api-v1.yaml"


def _setting(name: str, default: str | None = None) -> str | None:
    return os.environ.get(name) or dotenv_values(REPO_ROOT / ".env").get(name) or default


@pytest.fixture(scope="module")
def contract() -> dict[str, Any]:
    return yaml.safe_load(CONTRACT.read_text(encoding="utf-8"))


def _client(key_name: str) -> httpx.Client:
    key = _setting(key_name)
    if not key:
        pytest.skip(f"{key_name} is not set in .env")
    base = f"http://127.0.0.1:{_setting('DATA_API_HOST_PORT', '8080')}"
    client = httpx.Client(base_url=base, headers={"X-API-Key": key}, timeout=60)
    try:
        client.get("/actuator/health/readiness").raise_for_status()
    except httpx.HTTPError:
        pytest.skip(f"data-api-service is not running on {base}")
    return client


@pytest.fixture(scope="module")
def analyst() -> httpx.Client:
    return _client("ANALYST_API_KEY")


@pytest.fixture(scope="module")
def support_agent() -> httpx.Client:
    return _client("SUPPORT_AGENT_API_KEY")


def validate(contract: dict[str, Any], schema: str, body: Any) -> None:
    root = {"$ref": f"#/components/schemas/{schema}", "components": contract["components"]}
    errors = sorted(Draft202012Validator(root, format_checker=FormatChecker()).iter_errors(body), key=str)
    assert not errors, f"{schema}: " + "; ".join(f"{list(e.absolute_path)}: {e.message}" for e in errors[:5])


def get_ok(client: httpx.Client, path: str, **params: Any) -> Any:
    response = client.get(path, params=params)
    assert response.status_code == 200, f"{path}: {response.status_code} {response.text[:300]}"
    stale = response.json().get("freshness", {}).get("stale") if isinstance(response.json(), dict) else None
    assert (response.headers.get("Warning") == "stale") == bool(stale), "Warning header and freshness.stale disagree"
    return response.json()


@pytest.mark.parametrize(
    ("path", "params", "schema"),
    [
        ("/v1/platform/summary", {}, "PlatformSummary"),
        ("/v1/platform/runs", {"pageSize": 50}, "RunPage"),
        ("/v1/platform/runs", {"kind": "SILVER", "sort": "finishedAt:asc"}, "RunPage"),
        ("/v1/platform/quality", {}, "QualityReport"),
        ("/v1/platform/streams", {}, "StreamList"),
        ("/v1/datasets", {}, "DatasetList"),
        ("/v1/revenue/monthly", {}, "RevenueResponse"),
        ("/v1/revenue/monthly", {"policyType": "AUTO"}, "RevenueResponse"),
        ("/v1/claims/analytics", {}, "ClaimsResponse"),
        ("/v1/delinquency", {"pageSize": 200}, "DelinquencyResponse"),
        ("/v1/delinquency", {"bucket": "90+", "sort": "amount:asc"}, "DelinquencyResponse"),
    ],
)
def test_every_answer_matches_its_schema(analyst, contract, path, params, schema):
    validate(contract, schema, get_ok(analyst, path, **params))


def test_each_dataset_and_run_matches_its_schema(analyst, contract):
    for summary in get_ok(analyst, "/v1/datasets")["items"]:
        validate(contract, "Dataset", get_ok(analyst, f"/v1/datasets/{summary['name']}"))
    for run in get_ok(analyst, "/v1/platform/runs", pageSize=5)["items"]:
        validate(contract, "RunDetail", get_ok(analyst, f"/v1/platform/runs/{run['runId']}"))


def test_customer_360_is_masked_for_an_analyst_only(analyst, support_agent, contract):
    row = get_ok(analyst, "/v1/delinquency", pageSize=1)["items"]
    if not row:
        pytest.skip("nothing is overdue, so there is no customer id to ask for")
    customer = row[0]["customerId"]
    masked = get_ok(analyst, f"/v1/customers/{customer}/360")
    validate(contract, "Customer360", masked)
    assert "email" not in masked
    unmasked = get_ok(support_agent, f"/v1/customers/{customer}/360")
    validate(contract, "Customer360", unmasked)
    if masked["emailMasked"] is not None:
        assert unmasked["email"].split("@")[-1] == masked["emailMasked"].split("@")[-1]


@pytest.mark.parametrize(
    ("path", "params", "status", "field"),
    [
        ("/v1/revenue/monthly", {"policyType": "BOAT"}, 400, "policyType"),
        ("/v1/revenue/monthly", {"from": "2026-12-02"}, 400, "from"),
        ("/v1/delinquency", {"pageSize": 500}, 400, "pageSize"),
        ("/v1/delinquency", {"asOf": "2000-01-01"}, 404, "asOf"),
        ("/v1/platform/runs", {"sort": "rows:asc"}, 400, "sort"),
        ("/v1/platform/runs/no-such-run", {}, 404, None),
        ("/v1/datasets/no_such_dataset", {}, 404, None),
        ("/v1/customers/0/360", {}, 404, None),
    ],
)
def test_failures_are_problems(analyst, contract, path, params, status, field):
    response = analyst.get(path, params=params)
    assert response.status_code == status, response.text[:300]
    assert response.headers["content-type"].startswith("application/problem+json")
    validate(contract, "Problem", response.json())
    assert response.json().get("field") == field


def test_a_wrong_or_missing_key_is_refused():
    base = f"http://127.0.0.1:{_setting('DATA_API_HOST_PORT', '8080')}"
    try:
        no_key = httpx.get(f"{base}/v1/datasets", timeout=30)
    except httpx.HTTPError:
        pytest.skip("data-api-service is not running")
    assert no_key.status_code == 401
    assert httpx.get(f"{base}/v1/datasets", headers={"X-API-Key": "wrong"}, timeout=30).status_code == 401
