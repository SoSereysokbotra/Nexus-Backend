"""Simulator state transitions under transient vs. stale HTTP responses."""

from __future__ import annotations

import heapq
from datetime import timedelta
from decimal import Decimal

import httpx

from generator.profile import load_profile
from generator.simulate import PaymentState, PolicyState, Simulator


def _sim(handler) -> Simulator:
    sim = Simulator(load_profile("default"), seed=7, api_key="test-key")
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
