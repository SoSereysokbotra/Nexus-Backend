"""The history builder: invariants, determinism and defects (spec §4.6.5, §4.6.6)."""

from __future__ import annotations

import re
from collections import Counter
from datetime import UTC, date, datetime, time, timedelta

import pytest

from generator.profile import PERIODS_PER_YEAR, load_profile
from generator.world import (
    ORPHAN_CUSTOMER_ID_BASE,
    CountingIds,
    WorldBuilder,
    add_months,
)

AS_OF = date(2026, 12, 11)
HORIZON = datetime.combine(AS_OF, time(0), UTC)
SIZE = 2_000


def build(*, seed: int = 7, size: int = SIZE, clean: bool = False):
    profile = load_profile("default")
    if clean:
        profile = profile.with_defects({})
    builder = WorldBuilder(profile, seed=seed, as_of=AS_OF, ids=CountingIds())
    return builder, list(builder.bundles(size))


@pytest.fixture(scope="module")
def world():
    return build()


@pytest.fixture(scope="module")
def defect_keys(world):
    builder, _ = world
    return {(d.defect, d.key) for d in builder.defects}


def test_same_seed_gives_the_same_data():
    _, a = build(seed=11, size=300)
    _, b = build(seed=11, size=300)
    assert a == b


def test_other_seed_gives_other_data():
    _, a = build(seed=11, size=50)
    _, b = build(seed=12, size=50)
    assert a != b


def test_defects_change_only_the_defective_values():
    _, dirty = build(seed=5, size=300)
    _, clean = build(seed=5, size=300, clean=True)
    for d, c in zip(dirty, clean, strict=True):
        assert (d.customer.first_name, d.customer.registration_date) == (
            c.customer.first_name,
            c.customer.registration_date,
        )
        assert [p.premium_amount for p in d.policies] == [p.premium_amount for p in c.policies]
        assert len(d.payments) == len(c.payments)
        assert [x.claim_amount for x in d.claims] == [x.claim_amount for x in c.claims]


def test_claim_approved_over_amount_uses_the_defect_stream():
    clean_profile = load_profile("default").with_defects({})
    dirty_profile = clean_profile.with_defects({"claim_approved_over_amount": 0.8})
    dirty_builder = WorldBuilder(dirty_profile, seed=42, as_of=AS_OF, ids=CountingIds())
    clean_builder = WorldBuilder(clean_profile, seed=42, as_of=AS_OF, ids=CountingIds())

    assert dirty_builder.defects == []
    for index in range(100):
        dirty = dirty_builder.bundle(index)
        clean = clean_builder.bundle(index)
        assert dirty.customer == clean.customer
        assert dirty.policies == clean.policies
        assert dirty.payments == clean.payments
        assert [(c.claim_id, c.claim_amount, c.status, c.status_history) for c in dirty.claims] == [
            (c.claim_id, c.claim_amount, c.status, c.status_history) for c in clean.claims
        ]
    assert dirty_builder.defects


def test_nothing_happens_on_or_after_the_as_of_date(world):
    _, bundles = world
    for b in bundles:
        stamps = [b.customer.created_at, b.customer.updated_at]
        stamps += [t for p in b.policies for t in (p.created_at, p.updated_at)]
        stamps += [t for pay in b.payments for t in (pay.created_at, pay.updated_at, pay.payment_date) if t]
        stamps += [at for cl in b.claims for _, at in cl.status_history]
        assert all(t < HORIZON for t in stamps)
        assert b.customer.created_at <= b.customer.updated_at
        assert b.customer.registration_date < AS_OF


def test_timestamps_have_millisecond_precision(world):
    _, bundles = world
    for b in bundles[:200]:
        stamps = [b.customer.created_at] + [p.updated_at for p in b.policies] + [c.filed_at for c in b.claims]
        assert all(t.microsecond % 1000 == 0 for t in stamps)


def test_policies_follow_the_contract(world, defect_keys):
    _, bundles = world
    statuses = Counter()
    for b in bundles:
        for p in b.policies:
            statuses[p.status] += 1
            assert re.fullmatch(rf"POL-{p.created_at.year}-\d{{6,}}", p.policy_number)
            assert p.policy_number.endswith(f"{p.policy_id:06d}")
            if ("policy_end_before_start", str(p.policy_id)) in defect_keys:
                assert p.end_date < p.start_date
            else:
                assert p.end_date == add_months(p.start_date, 12) - timedelta(days=1)
            if ("policy_orphan_customer", str(p.policy_id)) in defect_keys:
                assert p.customer_id > ORPHAN_CUSTOMER_ID_BASE
            else:
                assert p.customer_id == b.customer.customer_id
            assert p.created_at <= p.updated_at
            if p.status == "PENDING":
                assert p.updated_at == p.created_at
    assert set(statuses) == {"PENDING", "ACTIVE", "EXPIRED", "CANCELLED", "LAPSED"}


def test_payments_follow_each_policys_premium_and_frequency(world):
    _, bundles = world
    for b in bundles:
        policies = {p.policy_id: p for p in b.policies}
        for pay in b.payments:
            policy = policies[pay.policy_id]
            assert pay.amount == policy.premium_amount
            assert pay.customer_id == policy.customer_id
            assert pay.currency == "USD"
            periods = PERIODS_PER_YEAR[policy.billing_frequency]
            offsets = {add_months(policy.start_date, k * (12 // periods)) for k in range(periods)}
            assert pay.due_date in offsets
            if pay.status in ("COMPLETED", "REFUNDED"):
                assert pay.payment_date is not None and pay.method is not None
                assert pay.created_at < pay.payment_date <= pay.updated_at
            else:
                assert pay.payment_date is None and pay.method is None
                assert pay.status in ("PENDING", "FAILED")


def test_claims_are_filed_on_policies_active_at_the_incident(world, defect_keys):
    builder, bundles = world
    profile = builder.profile
    claim_ids = set()
    for b in bundles:
        policies = {p.policy_id: p for p in b.policies}
        for c in b.claims:
            policy = policies[c.policy_id]
            assert c.claim_id not in claim_ids
            claim_ids.add(c.claim_id)
            assert re.fullmatch(rf"CLM-{c.filed_at.year}-\d{{6}}", c.claim_id)
            assert c.claim_type in profile.claims.type_mix[policy.policy_type].keys
            assert c.customer_id == policy.customer_id
            assert policy.start_date <= c.incident_date < AS_OF
            if ("policy_end_before_start", str(policy.policy_id)) not in defect_keys:
                assert c.incident_date <= policy.end_date
            if policy.status in ("CANCELLED", "LAPSED"):
                assert c.incident_date < policy.updated_at.date()
            assert c.incident_date <= c.filed_at.date()
            times = [at for _, at in c.status_history]
            assert times == sorted(times) and times[0] == c.filed_at
            assert c.status == c.status_history[-1][0] and c.updated_at == times[-1]
            assert (c.adjuster is None) == (c.status == "SUBMITTED")
            if c.status in ("APPROVED", "PAID"):
                if ("claim_approved_over_amount", c.claim_id) in defect_keys:
                    assert c.approved_amount > c.claim_amount
                else:
                    assert 0 < c.approved_amount <= c.claim_amount
            else:
                assert c.approved_amount is None
            assert c.object_id[:4] == int(c.filed_at.timestamp()).to_bytes(4, "big")


def test_identities_are_unique(world):
    _, bundles = world
    customers = [b.customer.customer_id for b in bundles]
    policies = [p.policy_id for b in bundles for p in b.policies]
    assert len(set(customers)) == len(customers)
    assert len(set(policies)) == len(policies)


def test_defect_rates_and_manifest_entries(world):
    builder, bundles = world
    counts = Counter(d.defect for d in builder.defects)
    customers = {b.customer.customer_id: b.customer for b in bundles}
    n_policies = sum(len(b.policies) for b in bundles)
    rates = builder.profile.defects
    # Binomial counts: expected +- 4 standard deviations.
    for defect, population in [
        ("email_case_or_whitespace", len(customers)),
        ("email_invalid", len(customers)),
        ("email_missing", len(customers)),
        ("policy_orphan_customer", n_policies),
    ]:
        expected = rates[defect] * population
        assert abs(counts[defect] - expected) <= 4 * (expected * (1 - rates[defect])) ** 0.5 + 1, defect

    for d in builder.defects:
        if d.entity == "customer":
            c = customers[int(d.key)]
            if d.field == "email":
                assert c.email == d.value
                if d.defect == "email_case_or_whitespace":
                    normalized = c.email.strip().lower()
                    assert normalized != c.email and re.fullmatch(r"[a-z0-9.]+@[a-z0-9.-]+\.[a-z]+", normalized)
                if d.defect == "email_invalid":
                    assert not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", c.email)
            else:
                assert fails_cus_003(c), f"customer {c.customer_id}: injected birth date passes CUS-003"
        assert d.expected


def fails_cus_003(customer) -> bool:
    """CUS-003 of ``data-quality/rules/customers.yaml``, in Python: born by the as-of date and
    18 to 110 years old at ``registration_date``, counted in calendar months as Spark's
    ``months_between(registration_date, date_of_birth) BETWEEN 216 AND 1320`` counts them."""
    dob, registered = customer.date_of_birth, customer.registration_date
    if dob is None:
        return False
    return dob > AS_OF or not add_months(dob, 18 * 12) <= registered <= add_months(dob, 110 * 12)


def test_the_age_rule_fails_exactly_the_injected_birth_dates():
    """± 0 for a deterministic defect (§18 M2), on the seed the lake was loaded from: every
    injected birth date fails CUS-003, and no clean customer does. A clean customer used to
    register a day before turning 18, and an injected "too old" birth date was measured at the
    as-of date instead of at registration."""
    builder, bundles = build(seed=20261211, size=10_000)
    injected = {int(d.key) for d in builder.defects if d.defect == "dob_implausible"}
    failing = {b.customer.customer_id for b in bundles if fails_cus_003(b.customer)}
    assert injected
    assert failing == injected, f"missed {sorted(injected - failing)}, extra {sorted(failing - injected)}"


def test_clean_profile_injects_nothing():
    builder, _ = build(size=300, clean=True)
    assert builder.defects == []


@pytest.mark.parametrize(
    ("start", "months", "expected"),
    [
        (date(2026, 1, 31), 1, date(2026, 2, 28)),
        (date(2028, 1, 31), 1, date(2028, 2, 29)),
        (date(2026, 11, 15), 3, date(2027, 2, 15)),
        (date(2026, 3, 31), 12, date(2027, 3, 31)),
    ],
)
def test_add_months_clamps_to_the_month_end(start, months, expected):
    assert add_months(start, months) == expected
