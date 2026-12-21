"""Simulator state transitions under transient vs. stale HTTP responses."""

from __future__ import annotations

import heapq
from datetime import timedelta
from decimal import Decimal

import httpx
import pytest

from generator.manifest import Manifest, read_manifest
from generator.profile import load_profile
from generator.simulate import PaymentState, PolicyState, Simulator


def _sim(handler, *, api_version: str = "v1") -> Simulator:
    sim = Simulator(load_profile("default"), seed=7, api_key="test-key", api_version=api_version)
    sim.http.close()
    sim.http = httpx.Client(transport=httpx.MockTransport(handler))
    return sim


def test_transient_failures_preserve_simulator_state() -> None:
    sim = _sim(lambda req: httpx.Response(503, text="unavailable", request=req))
    today = sim.today()

    sim.customers.add(1)
    assert sim._do_delete_customer() is True
    assert 1 in sim.customers

    sim.policies[10] = PolicyState(
        1, "AUTO", "MONTHLY", Decimal("100.00"), today, today + timedelta(days=30), "PENDING"
    )
    sim.pending.add(10)
    assert sim._do_activate_policy() is True
    assert 10 in sim.pending
    assert sim.policies[10].status == "PENDING"

    sim.policies[11] = PolicyState(
        1, "AUTO", "MONTHLY", Decimal("100.00"), today - timedelta(days=10), today + timedelta(days=20), "ACTIVE", today
    )
    sim.active.add(11)
    sim.open_policies[1] = 1
    assert sim._end_policy(11, "cancel", "cancel_policy") is True
    assert 11 in sim.active
    assert sim.policies[11].status == "ACTIVE"
    assert sim.open_policies[1] == 1

    heapq.heappush(sim.billing, (today, 11))
    assert sim._do_bill_payment() is True
    assert sim.policies[11].next_due == today
    assert sim.billing == [(today, 11)]

    sim.payments[20] = PaymentState(11, 1, today, "PENDING")
    sim.unsettled.add(20)
    sim.rng.random = lambda: 0.99  # forces the complete path
    assert sim._do_settle_payment() is True
    assert 20 in sim.unsettled

    sim.completed.append(21)
    assert sim._do_refund_payment() is True
    assert sim.completed == [21]

    sim.claims["CLM-1"] = ("APPROVED", Decimal("500.00"), "COLLISION")
    sim.open_claims.add("CLM-1")
    assert sim._do_advance_claim() is True
    assert "CLM-1" in sim.open_claims


def test_stale_responses_retire_stale_entities() -> None:
    sim = _sim(lambda req: httpx.Response(409, text="conflict", request=req))
    today = sim.today()

    sim.customers.add(1)
    assert sim._do_delete_customer() is True
    assert 1 not in sim.customers

    sim.policies[10] = PolicyState(
        1, "AUTO", "MONTHLY", Decimal("100.00"), today, today + timedelta(days=30), "PENDING"
    )
    sim.pending.add(10)
    assert sim._do_activate_policy() is True
    assert 10 not in sim.pending

    sim.completed.append(21)
    assert sim._do_refund_payment() is True
    assert sim.completed == []

    sim.claims["CLM-1"] = ("APPROVED", Decimal("500.00"), "COLLISION")
    sim.open_claims.add("CLM-1")
    assert sim._do_advance_claim() is True
    assert "CLM-1" not in sim.open_claims


def _manifest(sim: Simulator, directory) -> Manifest:
    manifest = Manifest("simulate", path="api", directory=directory, profile=sim.profile.name, seed=7, rate=1)
    sim.manifest = manifest
    return manifest


def _defects(manifest: Manifest) -> list[dict]:
    return [line for line in read_manifest(manifest.file) if line["type"] == "defect"]


def test_v2_refuses_a_padded_email_on_sign_up(tmp_path) -> None:
    requests: list[httpx.Request] = []

    def handler(req: httpx.Request) -> httpx.Response:
        requests.append(req)
        return httpx.Response(400, text="Invalid request", request=req)

    sim = _sim(handler, api_version="v2")
    manifest = _manifest(sim, tmp_path)
    # messy_email() can add surrounding spaces; v2 rejects those.
    sim._email = lambda email: ("  user@example.com  ", "email_case_or_whitespace")

    assert sim._do_sign_up() is True
    manifest.close({})

    assert [req.url.path for req in requests] == ["/v2/customers"]
    assert sim.stats.refused == 1
    assert sim.stats.defects == 0
    assert sim.stats.unexpected == 0
    assert len(sim.customers) == 0
    assert _defects(manifest) == []


def test_v2_accepts_an_upper_case_email_and_records_the_defect(tmp_path) -> None:
    requests: list[httpx.Request] = []

    def handler(req: httpx.Request) -> httpx.Response:
        requests.append(req)
        if req.url.path == "/v2/customers":
            return httpx.Response(201, json={"customerId": 1}, request=req)
        return httpx.Response(201, json={"policyId": 1}, request=req)

    sim = _sim(handler, api_version="v2")
    manifest = _manifest(sim, tmp_path)
    sim._email = lambda email: ("USER@Example.COM", "email_case_or_whitespace")

    assert sim._do_sign_up() is True
    manifest.close({})

    assert [req.url.path for req in requests] == ["/v2/customers", "/v1/policies"]
    assert sim.stats.refused == 0
    assert sim.stats.defects == 1
    assert sim.stats.unexpected == 0
    defects = _defects(manifest)
    assert len(defects) == 1
    assert defects[0]["value"] == "USER@Example.COM"
    assert defects[0]["expected"] == "normalized in Silver"


def test_v2_unexpected_201_for_a_bad_email_is_counted_unexpected() -> None:
    sim = _sim(lambda req: httpx.Response(201, json={"customerId": 1}, request=req), api_version="v2")
    sim._email = lambda email: ("not-an-email", "email_invalid")

    assert sim._do_sign_up() is True

    assert sim.stats.unexpected == 1
    assert sim.stats.refused == 0
    assert sim.stats.defects == 0


def test_v2_refuses_a_bad_email_on_update_without_a_defect(tmp_path) -> None:
    requests: list[httpx.Request] = []

    def handler(req: httpx.Request) -> httpx.Response:
        requests.append(req)
        return httpx.Response(400, text="Invalid request", request=req)

    sim = _sim(handler, api_version="v2")
    manifest = _manifest(sim, tmp_path)
    sim.customers.add(1)
    sim.customers.choice = lambda rng: 1
    sim.rng.choice = lambda seq: "email"
    sim._email = lambda email: ("still bad", "email_invalid")

    assert sim._do_update_customer() is True
    manifest.close({})

    assert [(req.method, req.url.path) for req in requests] == [("PATCH", "/v2/customers/1")]
    assert sim.stats.refused == 1
    assert sim.stats.defects == 0
    assert sim.stats.unexpected == 0
    assert 1 in sim.customers
    assert _defects(manifest) == []


def test_v1_default_still_accepts_a_bad_email_and_records_the_defect(tmp_path) -> None:
    requests: list[httpx.Request] = []

    def handler(req: httpx.Request) -> httpx.Response:
        requests.append(req)
        if req.url.path == "/v1/customers":
            return httpx.Response(201, json={"customerId": 1}, request=req)
        return httpx.Response(201, json={"policyId": 1}, request=req)

    sim = _sim(handler)  # default api_version is v1
    manifest = _manifest(sim, tmp_path)
    sim._email = lambda email: ("not-an-email", "email_invalid")

    assert sim.api_version == "v1"
    assert sim._do_sign_up() is True
    manifest.close({})

    assert requests[0].url.path == "/v1/customers"
    assert sim.stats.refused == 0
    assert sim.stats.defects == 1
    assert sim.stats.unexpected == 0
    assert len(_defects(manifest)) == 1


def test_unknown_api_version_is_rejected() -> None:
    with pytest.raises(ValueError):
        Simulator(load_profile("default"), seed=7, api_key="test-key", api_version="v3")
