"""Builds the source systems' history from a profile (spec §4.6.3, §4.6.5, §4.6.6).

One customer at a time, the builder samples the customer, their policy lines (each a
chain of yearly renewals), every instalment billed on them and every claim filed on
them, then plays each lifecycle forward to the as-of date. Records carry the values the
source databases store, so the legacy import path writes them as they are.

Determinism: customer ``i`` uses its own random streams derived from ``(seed, i)``, so the
same seed, profile, size and as-of date give the same data. Defects use a separate stream,
so a run with defects differs from a clean run only in the defective values.

Time: nothing happens on or after the as-of date (00:00 UTC). Timestamps have millisecond
precision, which both PostgreSQL and MongoDB store exactly.
"""

from __future__ import annotations

import math
import random
import unicodedata
from collections.abc import Iterator
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from decimal import ROUND_HALF_UP, Decimal
from typing import Protocol

from faker import Faker

from generator.profile import PERIODS_PER_YEAR, Profile

CENT = Decimal("0.01")
DAYS_PER_YEAR = 365.25

# Orphan references point far above any real identity value, so they stay orphans.
ORPHAN_CUSTOMER_ID_BASE = 9_000_000_000

DOCUMENTS_URL = "https://documents.nexus-insurance.example"

FAKER_LOCALES = {"US": "en_US", "CA": "en_CA", "GB": "en_GB", "AU": "en_AU", "DE": "de_DE", "FR": "fr_FR"}

# How each legacy defect is expected to be handled downstream (§4.6.6).
DEFECT_EXPECTATIONS = {
    "email_case_or_whitespace": "normalized in Silver",
    "email_invalid": "quarantined: CUS-002",
    "email_missing": "valid, flagged",
    "dob_implausible": "quarantined: CUS-003",
    "policy_end_before_start": "quarantined: POL-002",
    "policy_orphan_customer": "flagged as orphan (§8.3)",
    "claim_approved_over_amount": "quarantined: CLM-002",
}


# ---------------------------------------------------------------- records


@dataclass(slots=True)
class Customer:
    customer_id: int
    first_name: str
    last_name: str
    email: str | None
    phone: str | None
    date_of_birth: date | None
    address_line: str | None
    city: str | None
    country_code: str | None
    registration_date: date
    created_at: datetime
    updated_at: datetime
    deleted_at: datetime | None = None


@dataclass(slots=True)
class Policy:
    policy_id: int
    policy_number: str
    customer_id: int
    policy_type: str
    premium_amount: Decimal
    billing_frequency: str
    start_date: date
    end_date: date
    status: str
    created_at: datetime
    updated_at: datetime
    deleted_at: datetime | None = None


@dataclass(slots=True)
class Payment:
    """One billed instalment. ``payment_id`` is assigned by the database on insert."""

    policy_id: int
    customer_id: int
    amount: Decimal
    due_date: date
    payment_date: datetime | None
    method: str | None
    status: str
    created_at: datetime
    updated_at: datetime
    currency: str = "USD"


@dataclass(slots=True)
class Claim:
    object_id: bytes  # 12-byte MongoDB ObjectId; its timestamp is filed_at
    claim_id: str
    customer_id: int
    policy_id: int
    claim_type: str
    incident_date: date
    filed_at: datetime
    claim_amount: Decimal
    approved_amount: Decimal | None
    status: str
    status_history: list[tuple[str, datetime]]
    adjuster: tuple[str, str] | None
    documents: list[tuple[str, str]]
    updated_at: datetime


@dataclass(slots=True)
class Bundle:
    """Everything generated for one customer."""

    customer: Customer
    policies: list[Policy] = field(default_factory=list)
    payments: list[Payment] = field(default_factory=list)
    claims: list[Claim] = field(default_factory=list)


@dataclass(slots=True)
class Defect:
    """One injected defect: a ground-truth manifest entry (§4.6.6)."""

    defect: str
    entity: str
    key: str
    field: str
    value: str | None
    expected: str


class IdSource(Protocol):
    """Hands out identities. The legacy writer reserves them from the databases."""

    def customer_id(self) -> int: ...

    def policy_id(self) -> int: ...

    def claim_number(self, year: int) -> int: ...


class CountingIds:
    """Identities 1, 2, 3...: for in-memory datasets (tests, realism checks)."""

    def __init__(self) -> None:
        self._customer = 0
        self._policy = 0
        self._claims: dict[int, int] = {}

    def customer_id(self) -> int:
        self._customer += 1
        return self._customer

    def policy_id(self) -> int:
        self._policy += 1
        return self._policy

    def claim_number(self, year: int) -> int:
        self._claims[year] = self._claims.get(year, 0) + 1
        return self._claims[year]


# ---------------------------------------------------------------- builder


class WorldBuilder:
    def __init__(self, profile: Profile, *, seed: int, as_of: date, ids: IdSource):
        self.profile = profile
        self.seed = seed
        self.as_of = as_of
        self.horizon = datetime.combine(as_of, time(0), UTC)
        self.ids = ids
        self.defects: list[Defect] = []
        self._orphans = 0
        self._fakers = {code: Faker(locale) for code, locale in FAKER_LOCALES.items()}
        names = Faker("en_US")
        names.seed_instance(f"{seed}:adjusters")
        self.adjusters = [(f"ADJ-{n:02d}", names.name()) for n in range(1, profile.claims.adjusters + 1)]

    def bundles(self, count: int, *, start: int = 0) -> Iterator[Bundle]:
        for index in range(start, start + count):
            yield self.bundle(index)

    def bundle(self, index: int) -> Bundle:
        rng = random.Random(f"{self.seed}:{index}")
        defect_rng = random.Random(f"{self.seed}:{index}:defects")
        bundle = Bundle(self.customer(rng, defect_rng, index))
        segment = self.profile.payments.segment_mix.sample(rng)
        for line in range(self.profile.policies.lines_per_customer.sample(rng)):
            self._policy_line(bundle, line, segment, rng, defect_rng)
        return bundle

    # ---- customers

    def customer(self, rng: random.Random, defect_rng: random.Random, index: int) -> Customer:
        p = self.profile.customers
        age = p.age_at_as_of.sample(rng)
        dob = self.as_of - timedelta(days=math.floor(age * DAYS_PER_YEAR))
        # Registered within the history window, and never before the 18th birthday as the
        # calendar counts it, which is how CUS-003 counts it (365.25-day years can land a day
        # or two early and make an injected-looking defect out of a clean customer).
        adult_from = add_months(dob, 18 * 12)
        if adult_from >= self.as_of:  # sampled at exactly 18: 18 by the calendar on the last day
            dob = add_months(self.as_of - timedelta(days=1), -18 * 12)
            adult_from = add_months(dob, 18 * 12)
        window = min(self.profile.history_years * DAYS_PER_YEAR, max((self.as_of - adult_from).days, 1))
        registration = self.as_of - timedelta(days=1 + math.floor(rng.random() * window))
        created = self._time_on(registration, rng)

        country = p.country_mix.sample(rng)
        fake = self._fakers.get(country, self._fakers["US"])
        fake.seed_instance(f"{self.seed}:{index}:faker")
        first, last = fake.first_name()[:100], fake.last_name()[:100]
        email = f"{_ascii(first)}.{_ascii(last)}{rng.randint(1, 999)}@{fake.free_email_domain()}"
        phone = fake.phone_number()[:30] if rng.random() < p.has_phone else None
        if rng.random() < p.has_address:
            address, city = fake.street_address().replace("\n", ", ")[:255], fake.city()[:100]
        else:
            address = city = None

        tenure_years = (self.horizon - created).total_seconds() / 86400 / DAYS_PER_YEAR
        updated = created
        if rng.random() < 1 - math.exp(-p.update_rate_per_year * tenure_years):
            updated = created + (self.horizon - created) * rng.random()
            updated = _ms(min(updated, self.horizon - timedelta(milliseconds=1)))

        customer = Customer(
            self.ids.customer_id(),
            first,
            last,
            email,
            phone,
            dob,
            address,
            city,
            country,
            registration,
            created,
            updated,
        )
        self._customer_defects(customer, defect_rng)
        return customer

    def _customer_defects(self, c: Customer, rng: random.Random) -> None:
        d = self.profile.defects
        u = rng.random()
        if u < d["email_invalid"]:
            c.email = invalid_email(c.email, rng)
            self._record("email_invalid", "customer", c.customer_id, "email", c.email)
        elif u < d["email_invalid"] + d["email_missing"]:
            c.email = None
            self._record("email_missing", "customer", c.customer_id, "email", None)
        elif u < d["email_invalid"] + d["email_missing"] + d["email_case_or_whitespace"]:
            c.email = messy_email(c.email, rng)
            self._record("email_case_or_whitespace", "customer", c.customer_id, "email", c.email)
        if rng.random() < d["dob_implausible"]:
            kind = rng.choice(("future", "too_young", "too_old"))
            if kind == "future":
                c.date_of_birth = self.as_of + timedelta(days=rng.randint(1, 3650))
            elif kind == "too_young":
                c.date_of_birth = self.as_of - timedelta(days=rng.randint(1, 17 * 365))
            else:
                # Over 110 at registration, where CUS-003 measures the age; measured at the
                # as-of date instead, a customer who registered years ago could still pass.
                c.date_of_birth = c.registration_date - timedelta(days=rng.randint(111 * 366, 130 * 366))
            self._record("dob_implausible", "customer", c.customer_id, "date_of_birth", c.date_of_birth.isoformat())

    # ---- policies

    def _policy_line(self, b: Bundle, line: int, segment: str, rng: random.Random, defect_rng: random.Random) -> None:
        p = self.profile.policies
        c = b.customer
        policy_type = p.type_mix.sample(rng)
        frequency = p.billing_frequency_mix.sample(rng)
        base_annual = p.annual_premium[policy_type].sample(rng)
        if line == 0:
            created = c.created_at + timedelta(seconds=rng.randint(60, 3600))
        else:
            span = (self.horizon - c.created_at).total_seconds()
            created = _ms(c.created_at + timedelta(seconds=rng.random() * span))
        start = created.date() + timedelta(days=round(p.lead_days.sample(rng)))

        while created < self.horizon:
            age = (start - c.date_of_birth).days / DAYS_PER_YEAR if c.date_of_birth else 40.0
            periods = PERIODS_PER_YEAR[frequency]
            premium = money(base_annual * p.multiplier(policy_type, age) / periods)
            end = add_months(start, p.term_months) - timedelta(days=1)
            policy_id = self.ids.policy_id()
            policy = Policy(
                policy_id,
                f"POL-{created.year}-{policy_id:06d}",
                c.customer_id,
                policy_type,
                premium,
                frequency,
                start,
                end,
                "PENDING",
                created,
                created,
            )
            if defect_rng.random() < self.profile.defects["policy_orphan_customer"]:
                self._orphans += 1
                policy.customer_id = ORPHAN_CUSTOMER_ID_BASE + self._orphans
                self._record("policy_orphan_customer", "policy", policy_id, "customer_id", str(policy.customer_id))
            renews = self._play_policy(b, policy, segment, rng, defect_rng)
            if defect_rng.random() < self.profile.defects["policy_end_before_start"]:
                policy.end_date = policy.start_date - timedelta(days=defect_rng.randint(1, 30))
                self._record("policy_end_before_start", "policy", policy_id, "end_date", policy.end_date.isoformat())
            b.policies.append(policy)
            if not renews:
                return
            # The renewal is sold before the current term ends and starts the day after.
            created = max(
                self._time_on(end - timedelta(days=round(p.lead_days.sample(rng))), rng), created + timedelta(minutes=1)
            )
            start = end + timedelta(days=1)

    def _play_policy(
        self, b: Bundle, policy: Policy, segment: str, rng: random.Random, defect_rng: random.Random
    ) -> bool:
        """Plays one policy term forward: activation, instalments, claims, termination.

        Returns whether the line renews into another term.
        """
        p = self.profile.policies
        activated = max(self._time_on(policy.start_date, rng), policy.created_at + timedelta(minutes=5))
        if activated >= self.horizon:
            return False  # still PENDING on the as-of date

        # Termination candidates: cancellation (a Poisson event) and lapse (unpaid instalment).
        terminated: tuple[str, datetime] | None = None
        cancel_after = (
            rng.expovariate(p.cancellation_rate_per_year / DAYS_PER_YEAR)
            if p.cancellation_rate_per_year > 0
            else math.inf
        )
        if cancel_after < (policy.end_date - policy.start_date).days:
            cancel_day = policy.start_date + timedelta(days=math.floor(cancel_after))
            terminated = ("CANCELLED", max(self._time_on(cancel_day, rng), activated + timedelta(minutes=5)))

        lapse_at = self._instalments(b, policy, segment, activated, terminated, rng)
        if lapse_at is not None and (terminated is None or lapse_at < terminated[1]):
            terminated = ("LAPSED", lapse_at)

        expire_at = self._time_on(policy.end_date + timedelta(days=1), rng)
        if terminated is not None and terminated[1] < expire_at:
            coverage_end = min(terminated[1].date() - timedelta(days=1), policy.end_date)
            if terminated[1] < self.horizon:
                policy.status, policy.updated_at = terminated
            else:
                policy.status, policy.updated_at = "ACTIVE", activated
            self._claims(b, policy, activated, coverage_end, rng, defect_rng)
            return False

        if expire_at < self.horizon:
            policy.status, policy.updated_at = "EXPIRED", expire_at
        else:
            policy.status, policy.updated_at = "ACTIVE", activated
        self._claims(b, policy, activated, policy.end_date, rng, defect_rng)
        return rng.random() < p.renewal_rate

    # ---- payments

    def _instalments(
        self,
        b: Bundle,
        policy: Policy,
        segment_name: str,
        activated: datetime,
        terminated: tuple[str, datetime] | None,
        rng: random.Random,
    ) -> datetime | None:
        """Bills and settles the instalments of one term. Returns the lapse time, if any."""
        p = self.profile.payments
        segment = p.segment(segment_name)
        months = 12 // PERIODS_PER_YEAR[policy.billing_frequency]
        stop_day = terminated[1].date() if terminated else policy.end_date
        lapse_at = None
        k = 0
        while True:
            due = add_months(policy.start_date, k * months)
            k += 1
            if due > policy.end_date or due > stop_day or (lapse_at and due > lapse_at.date()):
                return lapse_at
            billed = max(
                self._time_on(due - timedelta(days=p.billing_lead_days), rng), activated + timedelta(minutes=1)
            )
            if billed >= self.horizon:
                return lapse_at
            events: list[tuple[str, datetime]] = []  # (status, at), in order
            method = None
            u = rng.random()
            if u < segment.default_prob:
                events.append(("FAILED", max(self._time_on(due, rng), billed + timedelta(minutes=1))))
                candidate = self._time_on(due + timedelta(days=p.lapse_after_days), rng)
                if lapse_at is None or candidate < lapse_at:
                    lapse_at = candidate
            else:
                if u < segment.default_prob + segment.late_prob:
                    paid_day = due + timedelta(days=max(1, round(p.days_late.sample(rng))))
                    if rng.random() < p.failed_attempt_given_late:
                        events.append(("FAILED", max(self._time_on(due, rng), billed + timedelta(minutes=1))))
                else:
                    paid_day = max(due - timedelta(days=round(p.paid_days_before_due.sample(rng))), billed.date())
                last = events[-1][1] if events else billed
                paid_at = max(self._time_on(paid_day, rng), last + timedelta(minutes=1))
                events.append(("COMPLETED", paid_at))
                method = p.method_mix.sample(rng)
                if rng.random() < p.refund_rate:
                    refund_day = paid_day + timedelta(days=max(1, round(p.refund_after_days.sample(rng))))
                    events.append(("REFUNDED", max(self._time_on(refund_day, rng), paid_at + timedelta(minutes=1))))

            happened = [e for e in events if e[1] < self.horizon]
            status, updated = happened[-1] if happened else ("PENDING", billed)
            paid = next((at for s, at in happened if s == "COMPLETED"), None)
            b.payments.append(
                Payment(
                    policy.policy_id,
                    policy.customer_id,
                    policy.premium_amount,
                    due,
                    paid,
                    method if paid else None,
                    status,
                    billed,
                    updated,
                )
            )

    # ---- claims

    def _claims(
        self,
        b: Bundle,
        policy: Policy,
        activated: datetime,
        coverage_end: date,
        rng: random.Random,
        defect_rng: random.Random,
    ) -> None:
        p = self.profile.claims
        rate = p.frequency_per_policy_year[policy.policy_type]
        if rate <= 0:
            return
        last_day = min(coverage_end, self.as_of - timedelta(days=1))
        elapsed = 0.0
        while True:
            elapsed += rng.expovariate(rate / DAYS_PER_YEAR)
            incident = policy.start_date + timedelta(days=math.floor(elapsed))
            if incident > last_day:
                return
            filed_day = incident + timedelta(days=round(p.filing_delay_days.sample(rng)))
            filed = max(self._time_on(filed_day, rng), activated + timedelta(minutes=1))
            if filed >= self.horizon:
                return
            b.claims.append(self._claim(policy, incident, filed, rng, defect_rng))

    def _claim(
        self, policy: Policy, incident: date, filed: datetime, rng: random.Random, defect_rng: random.Random
    ) -> Claim:
        p = self.profile.claims
        claim_type = p.type_mix[policy.policy_type].sample(rng)
        amount = money(p.amount_by_type[claim_type].sample(rng))
        processing = p.processing_days.sample(rng)
        review_after = min(p.review_after_days.sample(rng), processing / 2)
        reviewed = _ms(filed + timedelta(days=review_after, minutes=1))
        closed = _ms(max(filed + timedelta(days=processing), reviewed + timedelta(minutes=1)))
        approved = rng.random() < p.approval_rate[claim_type]
        ratio = p.approved_ratio.sample(rng)
        paid = _ms(closed + timedelta(days=p.payout_after_days.sample(rng)))
        adjuster = rng.choice(self.adjusters)
        kinds = [rng.choice(p.document_types) for _ in range(p.documents_per_claim.sample(rng))]
        object_id = int(filed.timestamp()).to_bytes(4, "big") + rng.randbytes(8)

        timeline = [("SUBMITTED", filed), ("UNDER_REVIEW", reviewed)]
        timeline += [("APPROVED", closed), ("PAID", paid)] if approved else [("REJECTED", closed)]
        history = [(s, at) for s, at in timeline if at < self.horizon]
        status = history[-1][0]
        claim_id = f"CLM-{filed.year}-{self.ids.claim_number(filed.year):06d}"
        claim = Claim(
            object_id=object_id,
            claim_id=claim_id,
            customer_id=policy.customer_id,
            policy_id=policy.policy_id,
            claim_type=claim_type,
            incident_date=incident,
            filed_at=filed,
            claim_amount=amount,
            approved_amount=money(float(amount) * ratio).min(amount) if status in ("APPROVED", "PAID") else None,
            status=status,
            status_history=history,
            adjuster=adjuster if status != "SUBMITTED" else None,
            documents=[
                (kind, f"{DOCUMENTS_URL}/{claim_id}/{n}-{kind.lower()}.pdf") for n, kind in enumerate(kinds, start=1)
            ],
            updated_at=history[-1][1],
        )
        if (
            claim.approved_amount is not None
            and defect_rng.random() < self.profile.defects["claim_approved_over_amount"]
        ):
            claim.approved_amount = money(float(amount) * defect_rng.uniform(1.05, 1.5))
            self._record("claim_approved_over_amount", "claim", claim_id, "approved_amount", str(claim.approved_amount))
        return claim

    # ---- helpers

    def _time_on(self, day: date, rng: random.Random) -> datetime:
        """A business-hours instant on ``day`` (07:00-21:00 UTC), millisecond precision."""
        return datetime.combine(day, time(0), UTC) + timedelta(
            seconds=rng.randint(7 * 3600, 21 * 3600 - 1), milliseconds=rng.randint(0, 999)
        )

    def _record(self, defect: str, entity: str, key: int | str, field_name: str, value: str | None) -> None:
        self.defects.append(Defect(defect, entity, str(key), field_name, value, DEFECT_EXPECTATIONS[defect]))


# ---------------------------------------------------------------- helpers


def add_months(day: date, months: int) -> date:
    """``day`` plus whole months, clamped to the last day of a shorter month."""
    month_index = day.month - 1 + months
    year, month = day.year + month_index // 12, month_index % 12 + 1
    for candidate in (day.day, 30, 29, 28):
        try:
            return date(year, month, min(day.day, candidate))
        except ValueError:
            continue
    raise AssertionError("unreachable")


def messy_email(email: str, rng: random.Random) -> str:
    """Upper/mixed case or surrounding whitespace: still a valid address once normalized."""
    kind = rng.choice(("upper", "title", "padded"))
    if kind == "upper":
        return email.upper()
    if kind == "title":
        local, domain = email.split("@", 1)
        return f"{local.title()}@{domain.capitalize()}"
    return f"{' ' * rng.randint(1, 2)}{email}{' ' * rng.randint(0, 2)}"


def invalid_email(email: str, rng: random.Random) -> str:
    local, domain = email.split("@", 1)
    kind = rng.choice(("no_at", "double_at", "no_dot", "space"))
    if kind == "no_at":
        return f"{local}{domain}"
    if kind == "double_at":
        return f"{local}@@{domain}"
    if kind == "no_dot":
        return f"{local}@{domain.split('.', 1)[0]}"
    return f"{local} @{domain}"


def _ascii(name: str) -> str:
    folded = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    return "".join(ch for ch in folded.lower() if ch.isalnum()) or "user"


def money(value: float) -> Decimal:
    return Decimal(repr(value)).quantize(CENT, rounding=ROUND_HALF_UP).max(CENT)


def _ms(value: datetime) -> datetime:
    return value.replace(microsecond=value.microsecond // 1000 * 1000)
