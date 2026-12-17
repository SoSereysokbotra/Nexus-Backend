"""Gold reconciles with the sources (spec §18 M3, §14 end-to-end, §7.4.1).

Every Gold dataset is recomputed here from the **source databases** (PostgreSQL and
MongoDB, read with the extractors' read-only roles), in plain Python with ``Decimal``, and
compared with what Trino reads from Gold: every row, every column, to the cent.

The oracle leaves out exactly what DQ left out, and nothing else: the records Silver
quarantined (their keys come from ``silver.quarantine_<entity>``), and, for a metric that
needs a reference, the rows whose reference is not there (orphans, §8.3). Everything else
(standardization, coverage, rounding) is re-derived from the definitions in §7.4.1, not
copied from the Spark code.

Two things are not re-derived: the region of a country, which is reference data and comes
from ``silver.country_region``, and the as-of date, which each Gold commit records in its
snapshot summary (``edl.as-of-date``).

Rounding follows Spark's decimal rules, because they are part of what is published: a
division gives a decimal with 6 (money) or 20 (ratio) places, rounded half-up, and the cast
to the column's type rounds half-up again.
"""

from __future__ import annotations

import decimal
import math
import os
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Any

import pytest
import trino
from psycopg.rows import dict_row

from ingestion import contracts, sources

pytestmark = pytest.mark.integration
decimal.getcontext().prec = 60

CENT = Decimal("0.01")
RATIO = Decimal("0.0001")
PERIODS_PER_YEAR = {"MONTHLY": 12, "QUARTERLY": 4, "ANNUAL": 1}
RECEIVED = ("COMPLETED", "REFUNDED")
UNPAID = ("PENDING", "FAILED")
CLOSED = ("APPROVED", "REJECTED", "PAID")
APPROVALS = ("APPROVED", "PAID")
TERMINATED = ("LAPSED", "CANCELLED")


# ------------------------------------------------------------------ rounding and terms


def half_up(value: Decimal, step: Decimal) -> Decimal:
    return value.quantize(step, rounding=ROUND_HALF_UP)


def money(value: Any) -> Decimal:
    return half_up(Decimal(value), CENT)


def money_divided(total: Decimal, by: int) -> Decimal:
    """Spark: ``decimal(38,2) / int`` is a ``decimal(38,6)``, then cast to ``decimal(18,2)``."""
    return half_up(half_up(total / by, Decimal("0.000001")), CENT)


def ratio(part: Decimal | int, whole: Decimal | int, places: str = "1e-18") -> Decimal | None:
    """Spark's decimal division (rounded at ``places``), then cast to ``decimal(10,4)``."""
    if whole == 0:
        return None
    return half_up(half_up(Decimal(part) / Decimal(whole), Decimal(places)), RATIO)


def days(value: float | None) -> Decimal | None:
    """A double cast to ``decimal(10,2)``: Spark rounds the double's shortest decimal form."""
    return None if value is None else half_up(Decimal(repr(value)), CENT)


def percentile(values: list[float], p: float) -> float | None:
    """Spark's exact ``percentile``: linear interpolation between the two nearest ranks."""
    if not values:
        return None
    ordered = sorted(values)
    position = (len(ordered) - 1) * p
    lower, higher = math.floor(position), math.ceil(position)
    if lower == higher:
        return ordered[lower]
    return (higher - position) * ordered[lower] + (position - lower) * ordered[higher]


def utc(value: datetime | None) -> datetime | None:
    return None if value is None else value.astimezone(UTC)


def month(value: date | datetime) -> date:
    day = value.astimezone(UTC).date() if isinstance(value, datetime) else value
    return day.replace(day=1)


def next_month(day: date) -> date:
    return date(day.year + day.month // 12, day.month % 12 + 1, 1)


def month_end(day: date) -> date:
    return date.fromordinal(next_month(day).toordinal() - 1)


def text(value: str | None) -> str | None:
    return None if value is None else value.strip()


def code(value: str | None) -> str | None:
    return None if value is None else value.strip().upper()


def annual(policy: dict) -> Decimal:
    return Decimal(policy["premium_amount"]) * PERIODS_PER_YEAR[code(policy["billing_frequency"])]


def coverage(policy: dict, as_of: date) -> tuple[date, date] | None:
    """§7.4.1: none while PENDING; a lapse or cancellation ends it the day before; never past as_of."""
    status = code(policy["status"])
    if status == "PENDING":
        return None
    end = policy["end_date"]
    if status in TERMINATED:
        end = min(end, date.fromordinal(utc(policy["updated_at"]).date().toordinal() - 1))
    end = min(end, as_of)
    return (policy["start_date"], end) if end >= policy["start_date"] else None


def history(claim: dict) -> list[tuple[str, datetime]]:
    return [(code(event["status"]), utc(event["at"])) for event in claim.get("status_history") or []]


def first_at(claim: dict, statuses: Iterable[str]) -> datetime | None:
    wanted = set(statuses)
    times = [at for status, at in history(claim) if status in wanted]
    return min(times) if times else None


def decimal_or_none(value: Any) -> Decimal | None:
    if value is None:
        return None
    return value.to_decimal() if hasattr(value, "to_decimal") else Decimal(value)


# ------------------------------------------------------------------ the two sides


@dataclass
class Sources:
    """The source rows as Silver holds them: quarantined records out, deleted ones flagged."""

    customers: list[dict]  # live: not deleted
    policies: list[dict]  # every policy Silver has (a lookup uses deleted ones too)
    payments: list[dict]
    claims: list[dict]
    regions: dict[str, str]
    read: dict[str, int]  # rows read from each source, before anything was left out

    @property
    def live_policies(self) -> list[dict]:
        return [p for p in self.policies if p["deleted_at"] is None]

    @property
    def policy_types(self) -> dict[int, str]:
        return {p["policy_id"]: code(p["policy_type"]) for p in self.policies}


def query(conn, sql: str) -> list[tuple]:
    cursor = conn.cursor()
    cursor.execute(sql)
    return cursor.fetchall()


@pytest.fixture(scope="module")
def lake():
    conn = trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST") or "127.0.0.1",
        port=int(os.environ.get("TRINO_HOST_PORT") or 8085),
        user="edl-reconcile",
        catalog="lake",
    )
    yield conn
    conn.close()


@pytest.fixture(scope="module")
def quarantined(lake) -> dict[str, set]:
    """The business keys Silver quarantined, per entity (§8.4)."""
    tables = {
        row[0] for row in query(lake, "SELECT table_name FROM information_schema.tables WHERE table_schema = 'silver'")
    }
    keys: dict[str, tuple[str, type]] = {
        "customers": ("customer_id", int),
        "policies": ("policy_id", int),
        "payments": ("payment_id", int),
        "claims": ("claim_id", str),
    }
    found: dict[str, set] = {}
    for entity, (key, kind) in keys.items():
        table = f"quarantine_{entity}"
        rows = (
            query(lake, f"SELECT DISTINCT json_extract_scalar(record, '$.{key}') FROM silver.{table}")
            if table in tables
            else []
        )
        found[entity] = {kind(row[0].strip()) for row in rows}
    return found


def postgres(contract_name: str, sql: str) -> list[dict]:
    contract = contracts.load(contract_name)
    source = sources.PostgresSource(contract, sources.POSTGRES_SOURCES[contract.source_system])
    with source.connect(autocommit=True) as conn, conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(sql)
        return list(cursor.fetchall())


@pytest.fixture(scope="module")
def src(lake, quarantined) -> Sources:
    sources.load_env()
    customers = postgres(
        "crm.customers", "SELECT customer_id, first_name, last_name, email, country_code, deleted_at FROM customers"
    )
    policies = postgres(
        "policy.policies",
        "SELECT policy_id, customer_id, policy_type, premium_amount, billing_frequency, start_date, end_date,"
        " status, updated_at, deleted_at FROM policies",
    )
    payments = postgres(
        "payment.payments",
        "SELECT payment_id, policy_id, customer_id, amount, due_date, payment_date, status FROM payments",
    )
    mongo = sources.MongoSource(contracts.load("claims.claims"))
    try:
        claims = list(mongo.client[mongo.DATABASE]["claims"].find({}))
    finally:
        mongo.close()
    regions = dict(query(lake, "SELECT country_code, region FROM silver.country_region WHERE NOT _is_deleted"))
    return Sources(
        customers=[
            c for c in customers if c["customer_id"] not in quarantined["customers"] and c["deleted_at"] is None
        ],
        policies=[p for p in policies if p["policy_id"] not in quarantined["policies"]],
        payments=[p for p in payments if p["payment_id"] not in quarantined["payments"]],
        claims=[c for c in claims if text(c["claim_id"]) not in quarantined["claims"]],
        regions=regions,
        read={"customers": len(customers), "policies": len(policies), "payments": len(payments), "claims": len(claims)},
    )


def as_of_of(lake, table: str) -> date:
    """The day the latest commit of a Gold table answers for (its snapshot summary)."""
    rows = query(
        lake, f"""SELECT summary['edl.as-of-date'] FROM gold."{table}$snapshots" ORDER BY committed_at DESC LIMIT 1"""
    )
    assert rows and rows[0][0], f"gold.{table} has no as-of date in its latest snapshot; publish it with build.py"
    return date.fromisoformat(rows[0][0])


def gold(lake, sql: str, key_columns: int) -> dict[tuple, tuple]:
    rows = query(lake, sql)
    normalized = [tuple(utc(v) if isinstance(v, datetime) else v for v in row) for row in rows]
    keyed = {row[:key_columns]: row[key_columns:] for row in normalized}
    assert len(keyed) == len(rows), "duplicate keys in a Gold table"
    return keyed


def assert_same(name: str, expected: dict, actual: dict) -> None:
    missing = sorted(expected.keys() - actual.keys(), key=str)
    extra = sorted(actual.keys() - expected.keys(), key=str)
    differ = [
        (k, expected[k], actual[k])
        for k in sorted(expected.keys() & actual.keys(), key=str)
        if expected[k] != actual[k]
    ]
    assert not (missing or extra or differ), (
        f"{name}: {len(missing)} rows missing, {len(extra)} extra, {len(differ)} different;"
        f" missing {missing[:3]}, extra {extra[:3]}, first differences {differ[:3]}"
    )


# ------------------------------------------------------------------ the datasets


def test_monthly_revenue_v2_matches_the_payments_source(lake, src):
    """Q2: money received per month and policy type, refunds taken off once."""
    types = src.policy_types
    groups: dict[tuple, list] = defaultdict(lambda: [0, Decimal(0), Decimal(0)])
    for payment in src.payments:
        status = code(payment["status"])
        if status not in RECEIVED or payment["policy_id"] not in types:
            continue
        group = groups[(month(payment["payment_date"]), types[payment["policy_id"]])]
        group[0] += 1
        group[1] += payment["amount"]
        if status == "REFUNDED":
            group[2] += payment["amount"]
    expected = {
        k: (n, money(gross), money(refunds), money(gross - refunds)) for k, (n, gross, refunds) in groups.items()
    }
    actual = gold(
        lake,
        "SELECT revenue_month, policy_type, completed_payment_count, gross_revenue, refunds, net_revenue"
        " FROM gold.monthly_revenue_v2",
        2,
    )
    assert_same("monthly_revenue_v2", expected, actual)


def test_customer_360_matches_every_source(lake, src):
    """Q1 (active customers) and the customer view, one row per live customer."""
    as_of = as_of_of(lake, "customer_360")
    active: dict[int, list] = defaultdict(lambda: [0, Decimal(0)])
    for policy in src.live_policies:
        if code(policy["status"]) == "ACTIVE" and policy["start_date"] <= as_of <= policy["end_date"]:
            active[policy["customer_id"]][0] += 1
            active[policy["customer_id"]][1] += annual(policy)
    paid: dict[int, dict] = defaultdict(
        lambda: {"paid": Decimal(0), "out": Decimal(0), "over": Decimal(0), "last": None}
    )
    for payment in src.payments:
        status, totals = code(payment["status"]), paid[payment["customer_id"]]
        if status == "COMPLETED":
            totals["paid"] += payment["amount"]
        if status in UNPAID:
            totals["out"] += payment["amount"]
            if payment["due_date"] < as_of:
                totals["over"] += payment["amount"]
        if status in RECEIVED and payment["payment_date"] is not None:
            at = utc(payment["payment_date"])
            totals["last"] = at if totals["last"] is None else max(totals["last"], at)
    claimed: dict[int, list] = defaultdict(lambda: [0, Decimal(0)])
    for claim in src.claims:
        claimed[claim["customer_id"]][0] += 1
        claimed[claim["customer_id"]][1] += decimal_or_none(claim["claim_amount"])

    expected = {}
    for customer in src.customers:
        cid = customer["customer_id"]
        email = None if customer["email"] is None else customer["email"].strip().lower()
        country = code(customer["country_code"])
        count, premium = active.get(cid, (0, Decimal(0)))
        totals = paid.get(cid, {"paid": Decimal(0), "out": Decimal(0), "over": Decimal(0), "last": None})
        n_claims, total_claimed = claimed.get(cid, (0, Decimal(0)))
        expected[(cid,)] = (
            f"{text(customer['first_name'])} {text(customer['last_name'])}",
            None if email is None else f"{email[:1]}***@{email.rsplit('@', 1)[-1]}",
            country,
            src.regions.get(country),
            count,
            money(premium),
            money(totals["paid"]),
            money(totals["out"]),
            money(totals["over"]),
            n_claims,
            money(total_claimed),
            totals["last"],
            count >= 1,
        )
    actual = gold(
        lake,
        "SELECT customer_id, full_name, email_masked, country_code, region, active_policy_count,"
        " total_annual_premium, lifetime_paid, outstanding_amount, overdue_amount, claim_count, total_claimed,"
        " last_payment_at, is_active_customer FROM gold.customer_360",
        1,
    )
    assert_same("customer_360", expected, actual)


def test_claims_analytics_matches_the_claims_source(lake, src):
    """Q3 (claims by type) and Q4 (processing time), per filing month."""
    types = src.policy_types
    groups: dict[tuple, dict] = defaultdict(
        lambda: {"n": 0, "claimed": Decimal(0), "approved": Decimal(0), "yes": 0, "decided": 0, "days": [], "open": 0}
    )
    for claim in src.claims:
        if claim["policy_id"] not in types:
            continue  # an orphan: no policy type to group it under (§8.3)
        group = groups[(month(claim["filed_at"]), types[claim["policy_id"]], code(claim["claim_type"]))]
        status = code(claim["status"])
        closed_at = first_at(claim, CLOSED)
        group["n"] += 1
        group["claimed"] += decimal_or_none(claim["claim_amount"])
        group["approved"] += decimal_or_none(claim.get("approved_amount")) or Decimal(0)
        group["yes"] += status in APPROVALS
        group["decided"] += status in CLOSED
        if closed_at is None:
            group["open"] += 1
        else:
            group["days"].append((closed_at.timestamp() - utc(claim["filed_at"]).timestamp()) / 86400)
    expected = {
        key: (
            g["n"],
            money(g["claimed"]),
            money(g["approved"]),
            ratio(g["yes"], g["decided"]),
            days(sum(g["days"]) / len(g["days"]) if g["days"] else None),
            days(percentile(g["days"], 0.5)),
            days(percentile(g["days"], 0.9)),
            g["open"],
        )
        for key, g in groups.items()
    }
    actual = gold(
        lake,
        "SELECT filed_month, policy_type, claim_type, claim_count, total_claimed, total_approved, approval_rate,"
        " avg_processing_days, p50_processing_days, p90_processing_days, open_claims FROM gold.claims_analytics",
        3,
    )
    assert_same("claims_analytics", expected, actual)


def test_claim_outcomes_match_the_claims_source(lake, src):
    """The per-claim detail the Data API totals from (§7.6): one row per claim with a known policy."""
    types = src.policy_types
    expected = {}
    for claim in src.claims:
        if claim["policy_id"] not in types:
            continue  # an orphan (§8.3), as in claims_analytics
        status = code(claim["status"])
        closed_at = first_at(claim, CLOSED)
        elapsed = None if closed_at is None else (closed_at.timestamp() - utc(claim["filed_at"]).timestamp()) / 86400
        expected[(text(claim["claim_id"]),)] = (
            month(claim["filed_at"]),
            types[claim["policy_id"]],
            code(claim["claim_type"]),
            money(decimal_or_none(claim["claim_amount"])),
            money(decimal_or_none(claim.get("approved_amount")) or Decimal(0)),
            status in CLOSED,
            status in APPROVALS,
            None if elapsed is None else round(elapsed, 6),
            closed_at is None,
        )
    rows = gold(
        lake,
        "SELECT claim_id, filed_month, policy_type, claim_type, claim_amount, approved_amount, is_decided,"
        " is_approved, round(processing_days, 6), is_open FROM gold.claim_outcomes",
        1,
    )
    assert_same("claim_outcomes", expected, rows)


def test_policy_performance_matches_the_policy_and_claims_sources(lake, src):
    """Coverage, new and lapsed policies, written and earned premium, claims paid, loss ratio.

    Nothing dated after the as-of date counts, so a publish for an earlier day reconciles too.
    """
    as_of = as_of_of(lake, "policy_performance")
    live = src.live_policies
    covered = [(p, span) for p in live if (span := coverage(p, as_of)) is not None]
    months: list[date] = []
    current, last = min(month(span[0]) for _, span in covered), month(as_of)
    while current <= last:
        months.append(current)
        current = next_month(current)
    grid = {(m, t) for m in months for t in {code(p["policy_type"]) for p in live}}

    rows: dict[tuple, dict] = {
        key: {"active": 0, "new": 0, "lapsed": 0, "written": Decimal(0), "earned": None, "paid": Decimal(0)}
        for key in grid
    }
    earned: dict[tuple, Decimal] = defaultdict(Decimal)
    for policy, (start, end) in covered:
        kind = code(policy["policy_type"])
        for m in months:
            first, final = max(start, m), min(end, month_end(m))
            if first <= final:
                rows[(m, kind)]["active"] += 1
                earned[(m, kind)] += annual(policy) * ((final - first).days + 1)
    for policy in live:
        kind, status = code(policy["policy_type"]), code(policy["status"])
        started = policy["start_date"]
        if status != "PENDING" and started <= as_of and (key := (month(started), kind)) in rows:
            rows[key]["new"] += 1
            rows[key]["written"] += annual(policy)
        ended = utc(policy["updated_at"]).date()
        if status == "LAPSED" and ended <= as_of and (key := (month(ended), kind)) in rows:
            rows[key]["lapsed"] += 1
    types = src.policy_types
    for claim in src.claims:
        paid_at = first_at(claim, ("PAID",))
        if paid_at is None or paid_at.date() > as_of or claim["policy_id"] not in types:
            continue
        if (key := (month(paid_at), types[claim["policy_id"]])) in rows:
            rows[key]["paid"] += decimal_or_none(claim.get("approved_amount")) or Decimal(0)

    expected = {}
    for key, r in rows.items():
        premium_earned = money_divided(earned[key], 365) if key in earned else money(0)
        claims_paid = money(r["paid"])
        expected[key] = (
            r["active"],
            r["new"],
            r["lapsed"],
            money(r["written"]),
            premium_earned,
            claims_paid,
            ratio(claims_paid, premium_earned, places="1e-20"),
        )
    actual = gold(
        lake,
        "SELECT month, policy_type, active_policies, new_policies, lapsed_policies, premium_written,"
        " premium_earned, claims_paid, loss_ratio FROM gold.policy_performance",
        2,
    )
    assert_same("policy_performance", expected, actual)


def test_payment_delinquency_matches_the_payments_source(lake, src):
    """Q5: every overdue payment on the as-of date, and its aging bucket."""
    as_of = as_of_of(lake, "payment_delinquency")

    def bucket(late: int) -> str:
        return "1-30" if late <= 30 else "31-60" if late <= 60 else "61-90" if late <= 90 else "90+"

    expected = {}
    for payment in src.payments:
        if code(payment["status"]) in UNPAID and payment["due_date"] < as_of:
            late = (as_of - payment["due_date"]).days
            expected[(payment["payment_id"],)] = (
                payment["customer_id"],
                payment["policy_id"],
                money(payment["amount"]),
                late,
                bucket(late),
                src.policy_types.get(payment["policy_id"]),  # null for a policy Silver lacks, never dropped
            )
    actual = gold(
        lake,
        "SELECT payment_id, customer_id, policy_id, amount, days_overdue, aging_bucket, policy_type"
        f" FROM gold.payment_delinquency WHERE as_of_date = DATE '{as_of.isoformat()}'",
        1,
    )
    assert expected, "nothing overdue: the check would pass without comparing anything"
    assert_same("payment_delinquency", expected, actual)


def test_every_source_row_is_in_silver_or_quarantined_and_the_exclusions_are_counted(lake, src, quarantined):
    """Nothing is lost between source and Gold: each row is in Silver or in quarantine (§8.4).

    The report lists what the checks above left out, as the Gold jobs count it (§8.3).
    """
    silver = {
        entity: query(lake, f"SELECT count(*) FROM silver.{entity}")[0][0]
        for entity in ("customers", "policies", "payments", "claims")
    }
    # CDC deletes leave a soft-deleted tombstone in Silver after the source row is gone;
    # the active Silver rows are the ones that must match the source.
    deleted_payments_retained = query(lake, "SELECT count(*) FROM silver.payments WHERE _is_deleted")[0][0]
    for entity, read in src.read.items():
        extra = deleted_payments_retained if entity == "payments" else 0
        assert silver[entity] - extra + len(quarantined[entity]) == read, (
            f"{entity}: {read} source rows, {silver[entity]} in Silver ({extra} retained tombstones), "
            f"{len(quarantined[entity])} quarantined"
        )

    known_customers = {c["customer_id"] for c in src.customers}
    types = src.policy_types
    report = {
        **{f"quarantined_{entity}": len(keys) for entity, keys in quarantined.items()},
        "deleted_customers_not_counted": src.read["customers"] - len(quarantined["customers"]) - len(src.customers),
        "deleted_policies_not_counted": len(src.policies) - len(src.live_policies),
        "payments_without_policy": sum(p["policy_id"] not in types for p in src.payments),
        "customer_360_orphan_payments": sum(p["customer_id"] not in known_customers for p in src.payments),
        "customer_360_orphan_claims": sum(c["customer_id"] not in known_customers for c in src.claims),
        "claims_without_policy": sum(c["policy_id"] not in types for c in src.claims),
        "paid_claims_without_policy": sum(
            first_at(c, ("PAID",)) is not None and c["policy_id"] not in types for c in src.claims
        ),
    }
    print("\nreconciliation exclusions:", report)
    assert report["quarantined_customers"] and report["payments_without_policy"], "the seed injects defects"
