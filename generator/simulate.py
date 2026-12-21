"""Realistic traffic through the service APIs (spec §4.6.2, §4.6.8 "API path").

The simulator loads what is open in the source systems (active customers, pending and
active policies, unsettled instalments, undecided claims) read-only, then performs one
business action at a time, at a steady rate: sign-ups, policy sales, activations,
billing, settlements, claims and their lifecycle, customer changes, cancellations,
expiries and lapses. Action weights and values come from the profile. Business dates
are real dates: a policy sold now starts within the profile's lead days.

It also sends deliberately invalid requests (``invalid_operation``), such as completing a
payment twice, and checks that the services reject them with a 4xx. Any 5xx, transport
error, or invalid request that is accepted counts as *unexpected*, and the command exits 1.

API-path defects are only those the v1 APIs accept (§4.2): messy or malformed emails.
They are logged to a manifest like the legacy path's.

With ``--api-version v2`` (default v1) only the customer-service calls use /v2. v2
validates the email with the CUS-002 rule: a bad email is expected to get a 400. It is
counted as refused and is not recorded as a defect, because no bad row is stored. A bad
email that v2 accepts counts as unexpected.
"""

from __future__ import annotations

import heapq
import random
import re
import sys
import time
from collections import Counter
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any

import httpx

from generator.manifest import Manifest
from generator.profile import PERIODS_PER_YEAR, Profile
from generator.sources import (
    CLAIMS_DB,
    CUSTOMER_DB,
    PAYMENT_DB,
    POLICY_DB,
    ServiceUrls,
    mongo_client,
    simulator_api_key,
)
from generator.world import (
    DAYS_PER_YEAR,
    CountingIds,
    Defect,
    WorldBuilder,
    add_months,
    invalid_email,
    messy_email,
    money,
)

RECENT_COMPLETED = 2_000

# Same rule as data-quality rule CUS-002 and customer-service v2 (spec §4.2, §11).
CUS002_EMAIL = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")


class Pool:
    """A set with O(1) add, remove and uniform random choice."""

    def __init__(self) -> None:
        self._items: list = []
        self._index: dict = {}

    def add(self, item) -> None:
        if item not in self._index:
            self._index[item] = len(self._items)
            self._items.append(item)

    def discard(self, item) -> None:
        i = self._index.pop(item, None)
        if i is None:
            return
        last = self._items.pop()
        if i < len(self._items):
            self._items[i] = last
            self._index[last] = i

    def choice(self, rng: random.Random):
        return rng.choice(self._items) if self._items else None

    def __contains__(self, item) -> bool:
        return item in self._index

    def __len__(self) -> int:
        return len(self._items)


@dataclass(slots=True)
class PolicyState:
    customer_id: int
    policy_type: str
    billing_frequency: str
    premium: Decimal
    start: date
    end: date
    status: str
    next_due: date | None = None


@dataclass(slots=True)
class PaymentState:
    policy_id: int
    customer_id: int
    due: date
    status: str


@dataclass
class Stats:
    started: float = field(default_factory=time.monotonic)
    actions: Counter = field(default_factory=Counter)
    statuses: Counter = field(default_factory=Counter)
    rejected_as_expected: Counter = field(default_factory=Counter)
    stale: Counter = field(default_factory=Counter)
    unexpected: int = 0
    idle: int = 0
    defects: int = 0
    refused: int = 0
    manifest: str = ""

    def render(self) -> str:
        elapsed = time.monotonic() - self.started
        total = sum(self.actions.values())
        lines = [
            f"simulate: {total:,} actions in {elapsed:,.0f} s ({total / max(elapsed, 1e-9):.1f}/s)",
            "  actions: " + ", ".join(f"{k} {v:,}" for k, v in self.actions.most_common()),
            "  HTTP: " + ", ".join(f"{k} {v:,}" for k, v in sorted(self.statuses.items())),
            "  invalid operations rejected as expected: "
            + (", ".join(f"{k} {v}" for k, v in self.rejected_as_expected.items()) or "none"),
            f"  stale (registry out of date, skipped): {sum(self.stale.values())}",
            f"  bad emails refused by the API: {self.refused}",
            f"  API-path defects sent: {self.defects}",
            f"  unexpected responses: {self.unexpected}",
            f"  manifest: {self.manifest}",
        ]
        return "\n".join(lines)


class Simulator:
    def __init__(
        self,
        profile: Profile,
        *,
        seed: int,
        urls: ServiceUrls | None = None,
        api_key: str | None = None,
        api_version: str = "v1",
        out=sys.stderr,
    ):
        if api_version not in ("v1", "v2"):
            raise ValueError(f"api_version must be v1 or v2, not {api_version!r}")
        self.profile = profile
        self.rng = random.Random(seed)
        self.seed = seed
        self.api_version = api_version
        self.urls = urls or ServiceUrls.from_env()
        self.http = httpx.Client(headers={"Authorization": f"ApiKey {api_key or simulator_api_key()}"}, timeout=10)
        self.out = out
        self.stats = Stats()
        self._clean = profile.with_defects({})
        self._builder = WorldBuilder(self._clean, seed=seed, as_of=self.today(), ids=CountingIds())
        self._signups = 0

        self.customers = Pool()
        self.dob: dict[int, date | None] = {}
        self.open_policies: Counter = Counter()  # customer_id -> PENDING/ACTIVE policies
        self.segment: dict[int, str] = {}
        self.policies: dict[int, PolicyState] = {}
        self.pending = Pool()
        self.active = Pool()
        self.billing: list[tuple[date, int]] = []  # heap of (bill date, policy_id)
        self.expiring: list[tuple[date, int]] = []  # heap of (end date, policy_id)
        self.lapsing: list[tuple[date, int]] = []  # heap of (lapse date, policy_id)
        self.payments: dict[int, PaymentState] = {}
        self.unsettled = Pool()
        self.completed: list[int] = []
        self.claims: dict[str, tuple[str, Decimal, str]] = {}  # claim_id -> (status, amount, claim_type)
        self.open_claims = Pool()
        self._last_stale = False

    @staticmethod
    def today() -> date:
        return datetime.now(UTC).date()

    # ---------------------------------------------------------------- state

    def load(self) -> None:
        """Reads what is open in the source systems (read-only roles)."""
        with CUSTOMER_DB.connect("extract") as conn:
            for customer_id, dob in conn.execute(
                "SELECT customer_id, date_of_birth FROM customers WHERE deleted_at IS NULL"
            ):
                self.customers.add(customer_id)
                self.dob[customer_id] = dob
        with POLICY_DB.connect("extract") as conn:
            rows = conn.execute(
                "SELECT policy_id, customer_id, policy_type, billing_frequency, premium_amount, "
                "start_date, end_date, status FROM policies "
                "WHERE status IN ('PENDING', 'ACTIVE') AND end_date >= start_date"
            ).fetchall()
        for policy_id, customer_id, ptype, freq, premium, start, end, status in rows:
            self.policies[policy_id] = PolicyState(customer_id, ptype, freq, premium, start, end, status)
            self.open_policies[customer_id] += 1
        with PAYMENT_DB.connect("extract") as conn:
            last_due: dict[int, date] = dict(
                conn.execute("SELECT policy_id, max(due_date) FROM payments GROUP BY policy_id")
            )
            for payment_id, policy_id, customer_id, due, status in conn.execute(
                "SELECT payment_id, policy_id, customer_id, due_date, status FROM payments "
                "WHERE status IN ('PENDING', 'FAILED')"
            ):
                self.payments[payment_id] = PaymentState(policy_id, customer_id, due, status)
                self.unsettled.add(payment_id)
                if status == "FAILED":  # unpaid: lapses unless collected in time
                    lapse_on = due + timedelta(days=self.profile.payments.lapse_after_days)
                    heapq.heappush(self.lapsing, (lapse_on, policy_id))
            self.completed = [
                r[0]
                for r in conn.execute(
                    "SELECT payment_id FROM payments WHERE status = 'COMPLETED' ORDER BY payment_date DESC LIMIT %s",
                    (RECENT_COMPLETED,),
                )
            ]
        for policy_id, state in self.policies.items():
            if state.status == "PENDING":
                self.pending.add(policy_id)
            else:
                last = last_due.get(policy_id)
                state.next_due = self._after(state, last) if last else state.start
                self._track_active(policy_id)
        with mongo_client("extract") as client:
            for doc in client[CLAIMS_DB]["claims"].find(
                {"status": {"$in": ["SUBMITTED", "UNDER_REVIEW", "APPROVED"]}},
                {"_id": 0, "claim_id": 1, "status": 1, "claim_amount": 1, "claim_type": 1},
            ):
                self.claims[doc["claim_id"]] = (doc["status"], doc["claim_amount"].to_decimal(), doc["claim_type"])
                self.open_claims.add(doc["claim_id"])
        print(
            f"simulate: loaded {len(self.customers):,} customers, {len(self.pending):,} pending and "
            f"{len(self.active):,} active policies, {len(self.unsettled):,} unsettled payments, "
            f"{len(self.open_claims):,} open claims",
            file=self.out,
        )

    def _after(self, state: PolicyState, due: date) -> date:
        return add_months(due, 12 // PERIODS_PER_YEAR[state.billing_frequency])

    def _schedule_billing(self, policy_id: int) -> None:
        state = self.policies[policy_id]
        if state.next_due is not None and state.next_due <= state.end:
            bill_on = state.next_due - timedelta(days=self.profile.payments.billing_lead_days)
            heapq.heappush(self.billing, (bill_on, policy_id))

    def _track_active(self, policy_id: int) -> None:
        """A policy became (or was loaded as) ACTIVE: bill it, and expire it after its end date."""
        self.active.add(policy_id)
        self._schedule_billing(policy_id)
        heapq.heappush(self.expiring, (self.policies[policy_id].end, policy_id))

    # ---------------------------------------------------------------- loop

    def run(self, *, rate: float, duration: float | None = None, actions: int | None = None) -> Stats:
        self.load()
        self.manifest = Manifest("simulate", path="api", profile=self.profile.name, seed=self.seed, rate=rate)
        self.stats.manifest = str(self.manifest.file)
        weights = self.profile.simulate.action_weights
        names, cumulative = list(weights), []
        total = 0.0
        for name in names:
            total += weights[name]
            cumulative.append(total)
        interval = 1.0 / rate
        next_at = time.monotonic()
        deadline = next_at + duration if duration else None
        try:
            while (actions is None or sum(self.stats.actions.values()) < actions) and (
                deadline is None or time.monotonic() < deadline
            ):
                for _ in range(8):  # retry with another action if idle
                    name = names[min(self._bisect(cumulative, self.rng.random() * total), len(names) - 1)]
                    if getattr(self, f"_do_{name}")():
                        self.stats.actions[name] += 1
                        break
                else:
                    self.stats.idle += 1
                next_at += interval
                delay = next_at - time.monotonic()
                if delay > 0:
                    time.sleep(delay)
                else:
                    next_at = time.monotonic()  # behind schedule: don't burst
        except KeyboardInterrupt:
            print(file=self.out)
        finally:
            self.manifest.close(dict(self.stats.actions), unexpected=self.stats.unexpected)
            self.http.close()
        return self.stats

    @staticmethod
    def _bisect(cumulative: list[float], x: float) -> int:
        lo, hi = 0, len(cumulative)
        while lo < hi:
            mid = (lo + hi) // 2
            if cumulative[mid] <= x:
                lo = mid + 1
            else:
                hi = mid
        return lo

    # ---------------------------------------------------------------- HTTP

    def _call(
        self, method: str, url: str, *, json: dict | None = None, expect: tuple[int, ...] = (200, 201, 204), action: str
    ) -> httpx.Response | None:
        self._last_stale = False
        try:
            response = self.http.request(method, url, json=json)
        except httpx.HTTPError as exc:
            self._unexpected(action, f"{method} {url}: {exc}")
            return None
        self.stats.statuses[response.status_code] += 1
        if response.status_code in expect:
            return response
        if response.status_code in (404, 409):
            self.stats.stale[action] += 1  # someone else changed it; not a fault
            self._last_stale = True
            return None
        self._unexpected(action, f"{method} {url} -> {response.status_code} {response.text[:300]}")
        return None

    def _unexpected(self, action: str, detail: str) -> None:
        self.stats.unexpected += 1
        print(f"UNEXPECTED [{action}] {detail}", file=self.out)

    # ---------------------------------------------------------------- customers

    def _customers_url(self, customer_id: int | None = None) -> str:
        """customer-service URL in the chosen API version (only customer calls change)."""
        suffix = f"/{customer_id}" if customer_id is not None else ""
        return f"{self.urls.customer}/{self.api_version}/customers{suffix}"

    def _expects_refusal(self, email: str) -> bool:
        """On v2, an email that fails the CUS-002 rule must get a 400 (no bad row stored)."""
        return self.api_version == "v2" and CUS002_EMAIL.match(email) is None

    def _email(self, email: str) -> tuple[str, str | None]:
        rates = self.profile.simulate.defects
        u = self.rng.random()
        if u < rates.get("email_invalid", 0):
            return invalid_email(email, self.rng), "email_invalid"
        if u < rates.get("email_invalid", 0) + rates.get("email_case_or_whitespace", 0):
            return messy_email(email, self.rng), "email_case_or_whitespace"
        return email, None

    def _record_defect(self, defect: str | None, customer_id: int, email: str) -> None:
        if defect:
            expected = {"email_invalid": "quarantined: CUS-002", "email_case_or_whitespace": "normalized in Silver"}
            self.manifest.defects(
                [Defect(defect, "customer", str(customer_id), "email", email, expected[defect])], path="api"
            )
            self.stats.defects += 1

    def _do_sign_up(self) -> bool:
        self._signups += 1
        index = self.seed * 1_000_000 + self._signups
        c = self._builder.customer(random.Random(f"{self.seed}:signup:{index}"), random.Random(0), index)
        email, defect = self._email(c.email)
        body = {
            "firstName": c.first_name,
            "lastName": c.last_name,
            "email": email,
            "phone": c.phone,
            "dateOfBirth": c.date_of_birth.isoformat() if c.date_of_birth else None,
            "addressLine": c.address_line,
            "city": c.city,
            "countryCode": c.country_code,
            "registrationDate": self.today().isoformat(),
        }
        if self._expects_refusal(email):
            response = self._call("POST", self._customers_url(), json=body, expect=(400,), action="sign_up")
            if response is not None:
                self.stats.refused += 1
            return True
        response = self._call("POST", self._customers_url(), json=body, expect=(201,), action="sign_up")
        if response is None:
            return True
        customer_id = response.json()["customerId"]
        self.customers.add(customer_id)
        self.dob[customer_id] = c.date_of_birth
        self._record_defect(defect, customer_id, email)
        self._sell(customer_id)  # a new customer buys a first policy
        return True

    def _do_update_customer(self) -> bool:
        customer_id = self.customers.choice(self.rng)
        if customer_id is None:
            return False
        fresh = self._builder.customer(random.Random(self.rng.random()), random.Random(0), self.rng.randint(1, 10**9))
        change = self.rng.choice(("address", "email", "phone"))
        defect, email = None, None
        if change == "address":
            body = {"addressLine": fresh.address_line or "1 Main Street", "city": fresh.city or "Springfield"}
        elif change == "email":
            email, defect = self._email(fresh.email)
            body = {"email": email}
        else:
            body = {"phone": fresh.phone or "+1 555 0100"}
        if change == "email" and self._expects_refusal(email or ""):
            response = self._call(
                "PATCH",
                self._customers_url(customer_id),
                json=body,
                expect=(400,),
                action="update_customer",
            )
            if response is not None:
                self.stats.refused += 1
            return True
        if (
            self._call(
                "PATCH",
                self._customers_url(customer_id),
                json=body,
                expect=(200,),
                action="update_customer",
            )
            is not None
        ):
            self._record_defect(defect, customer_id, email or "")
        return True

    def _do_delete_customer(self) -> bool:
        for _ in range(5):
            customer_id = self.customers.choice(self.rng)
            if customer_id is None:
                return False
            if self.open_policies[customer_id] == 0:  # only customers with nothing in force
                response = self._call(
                    "DELETE",
                    self._customers_url(customer_id),
                    expect=(204,),
                    action="delete_customer",
                )
                if response is not None or self._last_stale:
                    self.customers.discard(customer_id)
                return True
        return False

    # ---------------------------------------------------------------- policies

    def _sell(self, customer_id: int) -> None:
        p = self.profile.policies
        ptype, freq = p.type_mix.sample(self.rng), p.billing_frequency_mix.sample(self.rng)
        start = self.today() + timedelta(days=round(p.lead_days.sample(self.rng)))
        dob = self.dob.get(customer_id)
        age = (start - dob).days / DAYS_PER_YEAR if dob else 40.0
        premium = money(p.annual_premium[ptype].sample(self.rng) * p.multiplier(ptype, age) / PERIODS_PER_YEAR[freq])
        end = add_months(start, p.term_months) - timedelta(days=1)
        body = {
            "customerId": customer_id,
            "policyType": ptype,
            "premiumAmount": str(premium),
            "billingFrequency": freq,
            "startDate": start.isoformat(),
            "endDate": end.isoformat(),
        }
        response = self._call("POST", f"{self.urls.policy}/v1/policies", json=body, expect=(201,), action="sell_policy")
        if response is not None:
            policy_id = response.json()["policyId"]
            self.policies[policy_id] = PolicyState(customer_id, ptype, freq, premium, start, end, "PENDING")
            self.pending.add(policy_id)
            self.open_policies[customer_id] += 1

    def _do_sell_policy(self) -> bool:
        customer_id = self.customers.choice(self.rng)
        if customer_id is None:
            return False
        self._sell(customer_id)
        return True

    def _do_activate_policy(self) -> bool:
        today = self.today()
        for _ in range(10):
            policy_id = self.pending.choice(self.rng)
            if policy_id is None:
                return False
            state = self.policies[policy_id]
            if state.start <= today:
                response = self._call(
                    "POST",
                    f"{self.urls.policy}/v1/policies/{policy_id}/activate",
                    expect=(200,),
                    action="activate_policy",
                )
                if response is not None or self._last_stale:
                    self.pending.discard(policy_id)
                if response is not None:
                    state.status, state.next_due = "ACTIVE", state.start
                    self._track_active(policy_id)
                return True
        return False

    def _end_policy(self, policy_id: int, verb: str, action: str) -> bool:
        state = self.policies.get(policy_id)
        if state is None or state.status != "ACTIVE":
            return False
        response = self._call(
            "POST", f"{self.urls.policy}/v1/policies/{policy_id}/{verb}", expect=(200,), action=action
        )
        if response is not None or self._last_stale:
            self.active.discard(policy_id)
            state.status = "ENDED"
            self.open_policies[state.customer_id] -= 1
        return True

    def _do_cancel_policy(self) -> bool:
        policy_id = self.active.choice(self.rng)
        return policy_id is not None and self._end_policy(policy_id, "cancel", "cancel_policy")

    def _do_expire_policy(self) -> bool:
        today = self.today()
        while self.expiring and self.expiring[0][0] < today:
            _, policy_id = heapq.heappop(self.expiring)
            if self._end_policy(policy_id, "expire", "expire_policy"):
                return True
        return False

    def _do_lapse_policy(self) -> bool:
        today = self.today()
        while self.lapsing and self.lapsing[0][0] <= today:
            _, policy_id = heapq.heappop(self.lapsing)
            if self._end_policy(policy_id, "lapse", "lapse_policy"):
                return True
        return False

    # ---------------------------------------------------------------- payments

    def _do_bill_payment(self) -> bool:
        today = self.today()
        while self.billing and self.billing[0][0] <= today:
            _, policy_id = heapq.heappop(self.billing)
            state = self.policies[policy_id]
            if state.status != "ACTIVE" or state.next_due is None or state.next_due > state.end:
                continue
            due = state.next_due
            body = {
                "policyId": policy_id,
                "customerId": state.customer_id,
                "amount": str(state.premium),
                "dueDate": due.isoformat(),
            }
            response = self._call(
                "POST", f"{self.urls.payment}/v1/payments", json=body, expect=(201,), action="bill_payment"
            )
            if response is not None:
                state.next_due = self._after(state, due)
                self._schedule_billing(policy_id)
                payment_id = response.json()["paymentId"]
                self.payments[payment_id] = PaymentState(policy_id, state.customer_id, due, "PENDING")
                self.unsettled.add(payment_id)
            elif not self._last_stale:
                heapq.heappush(self.billing, (due, policy_id))
            return True
        return False

    def _do_settle_payment(self) -> bool:
        p = self.profile.payments
        today = self.today()
        for _ in range(10):
            payment_id = self.unsettled.choice(self.rng)
            if payment_id is None:
                return False
            pay = self.payments[payment_id]
            if pay.due - timedelta(days=p.paid_days_before_due.maximum) > today:
                continue  # too early to pay
            segment = p.segment(self.segment.setdefault(pay.customer_id, p.segment_mix.sample(self.rng)))
            u = self.rng.random()
            if u < segment.default_prob:  # never pays: fails, then the policy lapses
                response = (
                    self._call(
                        "POST",
                        f"{self.urls.payment}/v1/payments/{payment_id}/fail",
                        expect=(200,),
                        action="settle_payment",
                    )
                    if pay.status == "PENDING"
                    else None
                )
                if pay.status != "PENDING" or response is not None or self._last_stale:
                    self.unsettled.discard(payment_id)
                    heapq.heappush(self.lapsing, (pay.due + timedelta(days=p.lapse_after_days), pay.policy_id))
                return True
            if (
                u < segment.default_prob + segment.late_prob
                and pay.status == "PENDING"
                and pay.due <= today
                and self.rng.random() < p.failed_attempt_given_late
            ):
                if (
                    self._call(
                        "POST",
                        f"{self.urls.payment}/v1/payments/{payment_id}/fail",
                        expect=(200,),
                        action="settle_payment",
                    )
                    is not None
                ):
                    pay.status = "FAILED"
                return True
            body = {"method": p.method_mix.sample(self.rng)}
            response = self._call(
                "POST",
                f"{self.urls.payment}/v1/payments/{payment_id}/complete",
                json=body,
                expect=(200,),
                action="settle_payment",
            )
            if response is not None or self._last_stale:
                self.unsettled.discard(payment_id)
            if response is not None:
                self.completed.append(payment_id)
                del self.completed[:-RECENT_COMPLETED]
            return True
        return False

    def _do_refund_payment(self) -> bool:
        if not self.completed:
            return False
        index = self.rng.randrange(len(self.completed))
        payment_id = self.completed[index]
        response = self._call(
            "POST", f"{self.urls.payment}/v1/payments/{payment_id}/refund", expect=(200,), action="refund_payment"
        )
        if response is not None or self._last_stale:
            self.completed.pop(index)
        return True

    # ---------------------------------------------------------------- claims

    def _do_file_claim(self) -> bool:
        policy_id = self.active.choice(self.rng)
        if policy_id is None:
            return False
        state = self.policies[policy_id]
        c = self.profile.claims
        today = self.today()
        incident = max(today - timedelta(days=round(c.filing_delay_days.sample(self.rng))), state.start)
        claim_type = c.type_mix[state.policy_type].sample(self.rng)
        amount = money(c.amount_by_type[claim_type].sample(self.rng))
        documents = [
            {
                "type": kind,
                "uri": f"https://documents.nexus-insurance.example/upload/{self.rng.getrandbits(64):016x}.pdf",
            }
            for kind in (self.rng.choice(c.document_types) for _ in range(c.documents_per_claim.sample(self.rng)))
        ]
        body = {
            "customerId": state.customer_id,
            "policyId": policy_id,
            "claimType": claim_type,
            "incidentDate": incident.isoformat(),
            "claimAmount": str(amount),
            "documents": documents,
        }
        response = self._call("POST", f"{self.urls.claims}/v1/claims", json=body, expect=(201,), action="file_claim")
        if response is not None:
            claim_id = response.json()["claimId"]
            self.claims[claim_id] = ("SUBMITTED", amount, claim_type)
            self.open_claims.add(claim_id)
        return True

    def _do_advance_claim(self) -> bool:
        claim_id = self.open_claims.choice(self.rng)
        if claim_id is None:
            return False
        status, amount, claim_type = self.claims[claim_id]
        c = self.profile.claims
        url = f"{self.urls.claims}/v1/claims/{claim_id}"
        if status == "SUBMITTED":
            adjuster_id, name = self.rng.choice(self._builder.adjusters)
            nxt, response = (
                "UNDER_REVIEW",
                self._call(
                    "POST",
                    f"{url}/review",
                    json={"adjusterId": adjuster_id, "adjusterName": name},
                    expect=(200,),
                    action="advance_claim",
                ),
            )
        elif status == "UNDER_REVIEW" and self.rng.random() < c.approval_rate.get(claim_type, 0.8):
            approved = min(money(float(amount) * c.approved_ratio.sample(self.rng)), amount)
            nxt, response = (
                "APPROVED",
                self._call(
                    "POST",
                    f"{url}/approve",
                    json={"approvedAmount": str(approved)},
                    expect=(200,),
                    action="advance_claim",
                ),
            )
        elif status == "UNDER_REVIEW":
            nxt, response = "REJECTED", self._call("POST", f"{url}/reject", expect=(200,), action="advance_claim")
        else:
            nxt, response = "PAID", self._call("POST", f"{url}/pay", expect=(200,), action="advance_claim")
        if (response is not None and nxt in ("REJECTED", "PAID")) or (response is None and self._last_stale):
            self.open_claims.discard(claim_id)
            self.claims.pop(claim_id, None)
        elif response is not None:
            self.claims[claim_id] = (nxt, amount, claim_type)
        return True

    # ---------------------------------------------------------------- invalid operations

    def _do_invalid_operation(self) -> bool:
        """Sends a request the services must refuse; anything but the expected 4xx is a fault."""
        options: list[tuple[str, str, str, dict[str, Any] | None, int]] = []
        if self.completed:
            payment_id = self.rng.choice(self.completed)
            options.append(
                (
                    "complete_twice",
                    "POST",
                    f"{self.urls.payment}/v1/payments/{payment_id}/complete",
                    {"method": "CARD"},
                    409,
                )
            )
        if self.active:
            policy_id = self.active.choice(self.rng)
            options.append(
                ("activate_active_policy", "POST", f"{self.urls.policy}/v1/policies/{policy_id}/activate", None, 409)
            )
        under_review = [cid for cid in self.open_claims._items[:200] if self.claims[cid][0] == "UNDER_REVIEW"]
        if under_review:
            claim_id = self.rng.choice(under_review)
            over = self.claims[claim_id][1] * Decimal("1.5")
            options.append(
                (
                    "approve_over_claim_amount",
                    "POST",
                    f"{self.urls.claims}/v1/claims/{claim_id}/approve",
                    {"approvedAmount": str(over.quantize(Decimal("0.01")))},
                    422,
                )
            )
        today = self.today()
        options.append(
            (
                "policy_ends_before_start",
                "POST",
                f"{self.urls.policy}/v1/policies",
                {
                    "customerId": 1,
                    "policyType": "AUTO",
                    "premiumAmount": "10.00",
                    "billingFrequency": "ANNUAL",
                    "startDate": today.isoformat(),
                    "endDate": (today - timedelta(days=1)).isoformat(),
                },
                400,
            )
        )
        name, method, url, body, expected = self.rng.choice(options)
        try:
            response = self.http.request(method, url, json=body)
        except httpx.HTTPError as exc:
            self._unexpected("invalid_operation", f"{name}: {exc}")
            return True
        self.stats.statuses[response.status_code] += 1
        if response.status_code == expected:
            self.stats.rejected_as_expected[name] += 1
        else:
            self._unexpected(
                "invalid_operation", f"{name}: expected {expected}, got {response.status_code} {response.text[:300]}"
            )
        return True
