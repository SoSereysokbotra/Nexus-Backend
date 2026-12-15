"""The shared terms of spec §7.4.1, written once for every Gold dataset.

A Gold column is defined in words in the spec and in code here; a dataset module combines
these terms and never re-derives one. Each term is a Spark Column expression over the Silver
columns it names, so it works in any select, filter or aggregate.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

MONEY = "decimal(18,2)"
RATIO = "decimal(10,4)"
DAYS = "decimal(10,2)"

PERIODS_PER_YEAR = {"MONTHLY": 12, "QUARTERLY": 4, "ANNUAL": 1}
# Money that arrived: a refund is only possible after the payment completed (§7.4.1).
RECEIVED = ("COMPLETED", "REFUNDED")
UNPAID = ("PENDING", "FAILED")
# A claim's decision; APPROVED and PAID are the approvals among them.
DECIDED = ("APPROVED", "PAID", "REJECTED")
APPROVALS = ("APPROVED", "PAID")
# A policy that ended early: covered until the day before it ended.
TERMINATED = ("LAPSED", "CANCELLED")


def silver(spark, name: str) -> DataFrame:
    """A Silver table, every row: lookups (a policy's type) also use deleted records (§7.4.1)."""
    return spark.table(f"lake.silver.{name}")


def live(spark, name: str) -> DataFrame:
    """A Silver table without the records the source deleted: what Gold counts (§7.4.1)."""
    return silver(spark, name).filter(~F.col("_is_deleted"))


def month(column: str | Column) -> Column:
    """The UTC month of a date or timestamp, as the first day of that month."""
    return F.trunc(F.to_date(column), "month")


def annual_premium() -> Column:
    """``premium_amount`` times the periods per year of the policy's billing frequency."""
    periods = F.lit(None).cast("int")
    for frequency, count in PERIODS_PER_YEAR.items():
        periods = F.when(F.col("billing_frequency") == frequency, F.lit(count)).otherwise(periods)
    return (F.col("premium_amount") * periods).cast(MONEY)


def active_on(day: date) -> Column:
    """An active policy on ``day`` (§2.1 Q1): ACTIVE, and ``day`` within its dates."""
    d = F.lit(day)
    return (F.col("status") == "ACTIVE") & (F.col("start_date") <= d) & (d <= F.col("end_date"))


def with_coverage(policies: DataFrame, as_of: date, *, events: DataFrame | None = None) -> DataFrame:
    """Adds ``coverage_start`` and ``coverage_end``; a policy with no coverage gets nulls.

    A PENDING policy has none. A LAPSED or CANCELLED one is covered until the day before it
    ended: when M4 outbox events are available, that date comes from ``PolicyLapsed`` or
    ``PolicyCancelled`` ``effective_date``; otherwise it falls back to ``date(updated_at)``.
    No coverage runs past ``as_of``.
    """
    joined = policies
    end_date_ref = F.to_date("updated_at")
    if events is not None:
        ended_events = (
            events.filter(F.col("event_type").isin("PolicyLapsed", "PolicyCancelled"))
            .filter(F.col("effective_date") <= F.lit(as_of))
            .groupBy("policy_id")
            .agg(F.min("effective_date").alias("_event_ended_at"))
        )
        joined = policies.join(F.broadcast(ended_events), "policy_id", "left")
        end_date_ref = F.coalesce(F.col("_event_ended_at"), end_date_ref)

    ended = F.date_sub(end_date_ref, 1)
    end = F.when(F.col("status").isin(*TERMINATED), F.least(F.col("end_date"), ended)).otherwise(F.col("end_date"))
    end = F.least(end, F.lit(as_of))
    covered = (F.col("status") != "PENDING") & (end >= F.col("start_date"))
    result = joined.withColumn("coverage_start", F.when(covered, F.col("start_date"))).withColumn(
        "coverage_end", F.when(covered, end)
    )
    return result.drop("_event_ended_at") if events is not None else result


def processing_days() -> Column:
    """``closed_at - filed_at`` in days, fractional (§2.1 Q4); null while the claim is open."""
    seconds = F.col("closed_at").cast("double") - F.col("filed_at").cast("double")
    return F.when(F.col("closed_at").isNotNull(), seconds / 86400)


def share(part: Column, whole: Column) -> Column:
    """``part / whole`` as an exact decimal ratio; null when ``whole`` is zero."""
    numerator, denominator = part.cast("decimal(20,0)"), whole.cast("decimal(20,0)")
    return F.when(denominator != 0, (numerator / denominator).cast(RATIO))
