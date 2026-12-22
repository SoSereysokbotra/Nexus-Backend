"""Superset on the E2E lake, after a fresh start (spec §15.2, M6; ``docs/runbooks/rb-superset.md``).

``scripts/run_e2e.py`` starts the ``bi`` profile from an empty metadata database, so
``superset-init`` has just created the users, the ``Trino Gold`` connection and the example
dashboard. Through Superset's REST API, this module checks that:

* the example dashboard is there with its five charts, and each chart's query answers with
  rows, for ``admin`` and for ``analyst``;
* the dashboard's totals equal Gold read in Trino;
* the ``analyst`` login cannot change the database connection or a dataset, and has no SQL Lab;
* Trino gives the ``superset`` user Gold and refuses it Silver and the other catalogs. This
  lake has no Bronze table in Trino (batch Bronze is plain Parquet; the CDC tables appear
  when a stream first runs), so the Bronze rule is checked by ``tests/unit/test_trino_rules.py``.

The charts carry no saved ``query_context`` (the dashboard builds it in the browser), so each
query is built here from the chart's saved ``params``: its metrics, grouped by its x axis and
``groupby`` columns, as the chart groups them.
"""

from __future__ import annotations

import os
from collections.abc import Iterator
from decimal import Decimal
from typing import Any

import httpx
import pytest
import trino
import trino.exceptions

pytestmark = pytest.mark.e2e

DASHBOARD = "nexus-gold-revenue-claims"
DATABASE = "Trino Gold"
CHARTS = 5


class Superset:
    """One logged-in Superset user: a bearer token and the CSRF token for writes."""

    def __init__(self, base: str, username: str, password: str) -> None:
        self.username = username
        self.client = httpx.Client(base_url=base, timeout=120)
        response = self.client.post(
            "/api/v1/security/login",
            json={"username": username, "password": password, "provider": "db", "refresh": False},
        )
        assert response.status_code == 200, f"{username} login: {response.status_code}"
        self.client.headers["Authorization"] = f"Bearer {response.json()['access_token']}"
        csrf = self.client.get("/api/v1/security/csrf_token/")
        assert csrf.status_code == 200, f"{username} CSRF token: {csrf.status_code}"
        self.client.headers["X-CSRFToken"] = csrf.json()["result"]
        self.client.headers["Referer"] = base

    def get(self, path: str) -> Any:
        response = self.client.get(path)
        assert response.status_code == 200, f"{self.username} {path}: {response.status_code} {response.text[:300]}"
        return response.json()["result"]

    def chart_rows(self, chart: dict[str, Any], datasource_id: int) -> list[dict[str, Any]]:
        params = chart["form_data"]
        metrics = params.get("metrics") or [params["metric"]]
        columns = [column for column in (params.get("x_axis"), *params.get("groupby", [])) if column]
        query = {
            "datasource": {"id": datasource_id, "type": "table"},
            "queries": [{"metrics": metrics, "columns": columns, "row_limit": params.get("row_limit", 10000)}],
            "result_format": "json",
            "result_type": "full",
        }
        response = self.client.post("/api/v1/chart/data", json=query)
        name = chart["slice_name"]
        assert response.status_code == 200, f"{self.username} {name}: {response.status_code} {response.text[:300]}"
        result = response.json()["result"][0]
        assert not result.get("error"), f"{self.username} {name}: {result['error']}"
        return result["data"]


def _login(base: str, username: str, key_name: str) -> Iterator[Superset]:
    password = os.environ.get(key_name)
    if not password:
        pytest.fail(f"{key_name} is not set in .env")
    user = Superset(base, username, password)
    yield user
    user.client.close()


@pytest.fixture(scope="module")
def base_url(e2e_project: str) -> str:
    base = f"http://127.0.0.1:{os.environ.get('SUPERSET_HOST_PORT') or 8088}"
    response = httpx.get(f"{base}/health", timeout=30)
    assert response.status_code == 200, f"Superset /health: {response.status_code}"
    return base


@pytest.fixture(scope="module")
def admin(base_url: str) -> Iterator[Superset]:
    yield from _login(base_url, "admin", "SUPERSET_ADMIN_PASSWORD")


@pytest.fixture(scope="module")
def analyst(base_url: str) -> Iterator[Superset]:
    yield from _login(base_url, "analyst", "SUPERSET_ANALYST_PASSWORD")


@pytest.fixture(scope="module")
def dashboard(admin: Superset) -> dict[str, Any]:
    """The example dashboard's charts and datasets, as admin sees them."""
    charts = admin.get(f"/api/v1/dashboard/{DASHBOARD}/charts")
    datasets = admin.get(f"/api/v1/dashboard/{DASHBOARD}/datasets")
    return {"charts": charts, "datasets": {f"{d['id']}__table": d for d in datasets}}


def _rows_by_chart(user: Superset, dashboard: dict[str, Any]) -> dict[str, list[dict[str, Any]]]:
    rows = {}
    for chart in dashboard["charts"]:
        datasource = chart["form_data"]["datasource"]
        assert datasource in dashboard["datasets"], f"{chart['slice_name']}: dataset {datasource} not on the dashboard"
        rows[chart["slice_name"]] = user.chart_rows(chart, int(datasource.split("__")[0]))
    return rows


def test_the_example_dashboard_is_there_after_a_fresh_start(admin, analyst, dashboard):
    assert admin.get(f"/api/v1/dashboard/{DASHBOARD}")["dashboard_title"] == "Nexus Gold: Revenue and Claims"
    assert analyst.get(f"/api/v1/dashboard/{DASHBOARD}")["dashboard_title"] == "Nexus Gold: Revenue and Claims"
    assert len(dashboard["charts"]) == CHARTS, [chart["slice_name"] for chart in dashboard["charts"]]
    for user in (admin, analyst):
        rows = _rows_by_chart(user, dashboard)
        empty = [name for name, data in rows.items() if not data]
        assert not empty, f"{user.username}: no rows in {empty}"
        print(f"{user.username}: " + ", ".join(f"{name} {len(data)} rows" for name, data in sorted(rows.items())))


def test_the_dashboard_totals_equal_gold(analyst, dashboard, lake):
    rows = _rows_by_chart(analyst, dashboard)
    cur = lake.cursor()
    cur.execute("SELECT sum(net_revenue) FROM gold.monthly_revenue_v2")
    net_revenue = cur.fetchone()[0]
    cur.execute("SELECT sum(claim_count) FROM gold.claims_analytics")
    claims = cur.fetchone()[0]
    shown_revenue = Decimal(str(rows["Total net revenue"][0]["total_net_revenue"]))
    shown_claims = int(rows["Total claims"][0]["total_claims"])
    print(f"Superset: net revenue {shown_revenue}, claims {shown_claims}; Trino: {net_revenue}, {claims}")
    assert shown_revenue == Decimal(str(net_revenue))
    assert shown_claims == claims
    by_month = sum(Decimal(str(row["total_net_revenue"])) for row in rows["Net revenue by month"])
    assert by_month == Decimal(str(net_revenue))


def test_the_analyst_cannot_change_the_connection_or_a_dataset(admin, analyst, dashboard):
    databases = admin.get("/api/v1/database/")
    database_id = next(d["id"] for d in databases if d["database_name"] == DATABASE)
    dataset_id = next(iter(dashboard["datasets"].values()))["id"]
    attempts = {
        "edit the database": analyst.client.put(f"/api/v1/database/{database_id}", json={"database_name": "x"}),
        "edit a dataset": analyst.client.put(f"/api/v1/dataset/{dataset_id}", json={"description": "x"}),
        "delete a dataset": analyst.client.delete(f"/api/v1/dataset/{dataset_id}"),
        "run SQL Lab": analyst.client.post(
            "/api/v1/sqllab/execute/", json={"database_id": database_id, "sql": "SELECT 1", "runAsync": False}
        ),
    }
    allowed = {name: r.status_code for name, r in attempts.items() if r.status_code != 403}
    assert not allowed, f"the analyst was not refused (403): {allowed}"
    assert admin.get(f"/api/v1/database/{database_id}")["database_name"] == DATABASE


@pytest.mark.parametrize(
    ("sql", "allowed"),
    [
        ("SELECT count(*) FROM gold.monthly_revenue_v2", True),
        ("SELECT count(*) FROM silver.customers", False),
        ("SELECT count(*) FROM silver.claims", False),
        ("SELECT count(*) FROM system.runtime.nodes", False),
    ],
)
def test_trino_gives_superset_gold_only(e2e_project, sql, allowed):
    conn = trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST") or "127.0.0.1",
        port=int(os.environ.get("TRINO_HOST_PORT") or 8085),
        user="superset",
        catalog="lake",
    )
    try:
        cur = conn.cursor()
        if allowed:
            cur.execute(sql)
            assert cur.fetchone()[0] > 0
        else:
            with pytest.raises(trino.exceptions.TrinoUserError, match="Access Denied"):
                cur.execute(sql)
                cur.fetchall()
    finally:
        conn.close()
