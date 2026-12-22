"""The Data API on the E2E lake: personal data, the audit log and `/360` latency (spec §7.6, M6).

``scripts/run_e2e.py`` starts ``data-api-service`` once Gold is built, so its cache is empty
when this module starts. The module checks, against the real service:

* ``/v1/customers/{id}/360`` p95 on a cold cache (each customer's first read, from Trino) and
  on a warm one (the same customers again), against the targets of 2 s and 300 ms;
* the ``analyst`` key never receives a personal value from ``silver.customers`` (email,
  phone, date of birth, address line), on any endpoint, and its ``emailMasked`` follows the
  Gold rule;
* the ``support_agent`` key gets the real email from Silver in ``/360``, and nothing else;
* Trino refuses the PII columns to the service's two users, except ``email`` to ``data-api-pii``;
* every ``/360`` read of this module is in the audit log with its role, customer and outcome,
  and the audit log carries no email.

The tests run in file order: the latency test must be the first reader of each customer.
"""

from __future__ import annotations

import json
import math
import os
import re
import subprocess
import time
from collections import Counter
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import httpx
import pytest
import trino
import trino.exceptions

pytestmark = pytest.mark.e2e

REPO_ROOT = Path(__file__).resolve().parents[2]
AUDIT_LOGGER = "com.nexus.datalake.dataapi.audit"
SAMPLE_SIZE = 200  # customers read for the latency figures
COLD_P95_TARGET_S = 2.0
WARM_P95_TARGET_S = 0.3
# An address that is not masked: a local part of two or more characters before the @. The Gold
# mask leaves one character and three asterisks (j***@example.com), so it never matches.
UNMASKED_EMAIL = re.compile(r"[A-Za-z0-9._%+-]{2,}@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+")
# Spec §13: the personal columns Silver keeps and Gold does not expose.
PII_FIELDS = {"email", "phone", "dateOfBirth", "addressLine"}


def p95(seconds: list[float]) -> float:
    """Nearest rank: the smallest value with at least 95 % of the reads at or below it."""
    ordered = sorted(seconds)
    return ordered[math.ceil(0.95 * len(ordered)) - 1]


def strings(value: Any, path: str = "") -> Iterator[tuple[str, str]]:
    """Every key and every string value of a JSON answer, with where it was found."""
    if isinstance(value, dict):
        for key, item in value.items():
            yield f"{path}.{key}", key
            yield from strings(item, f"{path}.{key}")
    elif isinstance(value, list):
        for index, item in enumerate(value):
            yield from strings(item, f"{path}[{index}]")
    elif isinstance(value, str):
        yield path, value


def masked(email: str) -> str:
    local, domain = email.split("@", 1)
    return f"{local[0]}***@{domain}"


class Reader:
    """Calls the API with one role's key and remembers every `/360` read for the audit check."""

    def __init__(self, base: str, role: str, key: str, reads: list[tuple[str, int, str]]) -> None:
        self.role = role
        self.client = httpx.Client(base_url=base, headers={"X-API-Key": key}, timeout=60)
        self.reads = reads

    def get(self, path: str, **params: Any) -> Any:
        response = self.client.get(path, params=params)
        assert response.status_code == 200, f"{self.role} {path}: {response.status_code} {response.text[:300]}"
        return response.json()

    def customer(self, customer_id: int) -> tuple[httpx.Response, float]:
        started = time.perf_counter()
        response = self.client.get(f"/v1/customers/{customer_id}/360")
        elapsed = time.perf_counter() - started
        outcome = "OK" if response.status_code == 200 else response.json().get("code", str(response.status_code))
        self.reads.append((self.role, customer_id, outcome))
        return response, elapsed


@pytest.fixture(scope="module")
def base_url(e2e_project: str) -> str:
    base = f"http://127.0.0.1:{os.environ.get('DATA_API_HOST_PORT') or 8080}"
    try:
        httpx.get(f"{base}/actuator/health/readiness", timeout=10).raise_for_status()
    except httpx.HTTPError as error:
        pytest.fail(f"data-api-service is not ready on {base}: {error}")
    return base


@pytest.fixture(scope="module")
def reads() -> list[tuple[str, int, str]]:
    return []


def _reader(base_url: str, role: str, key_name: str, reads: list[tuple[str, int, str]]) -> Iterator[Reader]:
    key = os.environ.get(key_name)
    if not key:
        pytest.fail(f"{key_name} is not set in .env")
    reader = Reader(base_url, role, key, reads)
    yield reader
    reader.client.close()


@pytest.fixture(scope="module")
def analyst(base_url: str, reads: list[tuple[str, int, str]]) -> Iterator[Reader]:
    for reader in _reader(base_url, "analyst", "ANALYST_API_KEY", reads):
        # The service warms Trino at start with this answer (§7.6); wait for it, so the cold
        # figure is a cold cache, not a Trino that has answered nothing yet. Not cached itself.
        deadline = time.monotonic() + 120
        while reader.client.get("/v1/platform/summary").status_code != 200:
            assert time.monotonic() < deadline, "the platform summary did not answer within 2 minutes"
            time.sleep(5)
        yield reader


@pytest.fixture(scope="module")
def support_agent(base_url: str, reads: list[tuple[str, int, str]]) -> Iterator[Reader]:
    yield from _reader(base_url, "support_agent", "SUPPORT_AGENT_API_KEY", reads)


@pytest.fixture(scope="module")
def silver_pii(lake) -> dict[int, dict[str, Any]]:
    """Each customer's personal values in Silver, read as the E2E user (all access)."""
    cur = lake.cursor()
    cur.execute("SELECT customer_id, email, phone, date_of_birth, address_line FROM silver.customers")
    return {
        row[0]: {"email": row[1], "phone": row[2], "date_of_birth": row[3], "address_line": row[4]}
        for row in cur.fetchall()
    }


@pytest.fixture(scope="module")
def sample(lake) -> list[int]:
    """SAMPLE_SIZE customers of Customer 360, spread evenly over its ids."""
    cur = lake.cursor()
    cur.execute("SELECT customer_id FROM gold.customer_360 ORDER BY customer_id")
    ids = [row[0] for row in cur.fetchall()]
    assert ids, "gold.customer_360 is empty"
    step = max(1, len(ids) // SAMPLE_SIZE)
    return ids[::step][:SAMPLE_SIZE]


def test_customer_360_p95_on_a_cold_and_a_warm_cache(analyst, sample):
    cold, warm = [], []
    for customer_id in sample:
        response, elapsed = analyst.customer(customer_id)
        assert response.status_code == 200, response.text[:300]
        cold.append(elapsed)
    for customer_id in sample:
        response, elapsed = analyst.customer(customer_id)
        assert response.status_code == 200, response.text[:300]
        warm.append(elapsed)
    report = {
        "customers": len(sample),
        "cold_p95_ms": round(p95(cold) * 1000, 1),
        "cold_p50_ms": round(sorted(cold)[len(cold) // 2] * 1000, 1),
        "cold_max_ms": round(max(cold) * 1000, 1),
        "warm_p95_ms": round(p95(warm) * 1000, 1),
        "warm_p50_ms": round(sorted(warm)[len(warm) // 2] * 1000, 1),
        "warm_max_ms": round(max(warm) * 1000, 1),
    }
    print("customer_360 latency:", json.dumps(report))
    assert p95(cold) < COLD_P95_TARGET_S, report
    assert p95(warm) < WARM_P95_TARGET_S, report


def _analyst_answers(analyst: Reader) -> Iterator[tuple[str, Any]]:
    """Every GET endpoint of the API, as the analyst; the paged ones page by page."""
    for path in (
        "/v1/platform/summary",
        "/v1/platform/quality",
        "/v1/platform/streams",
        "/v1/revenue/monthly",
        "/v1/claims/analytics",
    ):
        yield path, analyst.get(path)
    datasets = analyst.get("/v1/datasets")
    yield "/v1/datasets", datasets
    for item in datasets["items"]:
        yield f"/v1/datasets/{item['name']}", analyst.get(f"/v1/datasets/{item['name']}")
    runs = analyst.get("/v1/platform/runs", pageSize=200)
    yield "/v1/platform/runs", runs
    for item in runs["items"][:20]:
        yield f"/v1/platform/runs/{item['runId']}", analyst.get(f"/v1/platform/runs/{item['runId']}")
    page = 1
    while True:
        answer = analyst.get("/v1/delinquency", pageSize=200, page=page)
        yield f"/v1/delinquency?page={page}", answer
        if page >= answer["page"]["totalPages"]:
            break
        page += 1


def test_an_analyst_never_receives_unmasked_personal_data(analyst, sample, silver_pii):
    phones = {pii["phone"] for pii in silver_pii.values() if pii["phone"]}
    addresses = {pii["address_line"] for pii in silver_pii.values() if pii["address_line"]}
    emails = {pii["email"].lower() for pii in silver_pii.values() if pii["email"]}

    answers = list(_analyst_answers(analyst))
    with_email = 0
    for customer_id in sample:
        response, _ = analyst.customer(customer_id)
        body = response.json()
        answers.append((f"/v1/customers/{customer_id}/360", body))
        email = silver_pii[customer_id]["email"]
        assert body["emailMasked"] == (masked(email) if email else None), customer_id
        with_email += email is not None

    leaks = []
    for path, body in answers:
        for where, text in strings(body):
            key = where.rsplit(".", 1)[-1]
            if text == key and key in PII_FIELDS:
                leaks.append(f"{path} {where}: a field named {key}")
            elif text in phones or text in addresses or text.lower() in emails:
                leaks.append(f"{path} {where}: a value from silver.customers")
            elif UNMASKED_EMAIL.search(text):
                leaks.append(f"{path} {where}: an unmasked email")
    print(f"analyst: {len(answers)} answers checked, {with_email} of {len(sample)} customers with an email")
    assert not leaks, leaks[:10]


def test_a_support_agent_gets_the_real_email_from_silver(support_agent, sample, silver_pii):
    shown = 0
    for customer_id in sample[:50]:
        response, _ = support_agent.customer(customer_id)
        assert response.status_code == 200, response.text[:300]
        body = response.json()
        email = silver_pii[customer_id]["email"]
        assert body.get("email") == email, customer_id
        assert body["emailMasked"] == (masked(email) if email else None), customer_id
        shown += email is not None
        other = [key for key in body if key in PII_FIELDS - {"email"}]
        assert not other, f"customer {customer_id}: {other}"
    assert shown, "no customer of the sample has an email"
    response, _ = support_agent.customer(0)
    assert response.status_code == 404


@pytest.mark.parametrize(
    ("user", "column"),
    [
        ("data-api", "email"),
        ("data-api", "phone"),
        ("data-api-pii", "phone"),
        ("data-api-pii", "date_of_birth"),
        ("data-api-pii", "address_line"),
    ],
)
def test_trino_refuses_the_personal_columns_to_the_service(e2e_project, user, column):
    conn = trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST") or "127.0.0.1",
        port=int(os.environ.get("TRINO_HOST_PORT") or 8085),
        user=user,
        catalog="lake",
    )
    try:
        cur = conn.cursor()
        with pytest.raises(trino.exceptions.TrinoUserError, match="Access Denied"):
            cur.execute(f"SELECT {column} FROM silver.customers LIMIT 1")
            cur.fetchall()
        if user == "data-api-pii":
            cur.execute("SELECT email FROM silver.customers LIMIT 1")
            assert len(cur.fetchall()) == 1
    finally:
        conn.close()


def _audit_events(project: str) -> tuple[list[dict[str, Any]], list[str]]:
    result = subprocess.run(
        [
            "docker",
            "compose",
            "-p",
            project,
            "--profile",
            "query",
            "logs",
            "--no-color",
            "--no-log-prefix",
            "data-api-service",
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        encoding="utf-8",
        errors="replace",
        timeout=120,
        check=False,
    )
    assert result.returncode == 0, result.stderr[-2000:]
    events, lines = [], []
    for line in result.stdout.splitlines():
        if not line.startswith("{"):
            continue
        record = json.loads(line)
        if record.get("log", {}).get("logger") == AUDIT_LOGGER:
            events.append(record)
            lines.append(line)
    return events, lines


def test_every_customer_360_read_is_in_the_audit_log(e2e_project, reads):
    assert reads, "no /360 read was made; run the whole module"
    expected = Counter(reads)
    deadline = time.monotonic() + 30
    while True:
        events, lines = _audit_events(e2e_project)
        logged = Counter((e["role"], int(e["customerId"]), e["outcome"]) for e in events)
        missing = expected - logged
        if not missing or time.monotonic() > deadline:
            break
        time.sleep(2)
    print(f"audit log: {len(events)} customer_360_read events for {len(reads)} reads of this module")
    assert not missing, f"{sum(missing.values())} reads not in the audit log, e.g. {list(missing)[:5]}"
    assert all(e["event"] == "customer_360_read" for e in events)
    shown = [e for e in events if e["emailUnmasked"]]
    assert all(e["role"] == "support_agent" and e["outcome"] == "OK" for e in shown), shown[:5]
    assert not [line for line in lines if UNMASKED_EMAIL.search(line)], "an email is in the audit log"
