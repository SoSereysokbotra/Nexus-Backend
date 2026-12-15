"""gold.monthly_revenue: how much money came in, by month and policy type (§7.4, §2.1 Q2).

The definition is the contract with the business (§2.1), so it is written once, here:

* ``gross_revenue`` — sum of ``amount`` for payments whose ``status`` is COMPLETED, in the UTC
  month of ``payment_date``;
* ``refunds`` — sum of ``amount`` for payments whose ``status`` is REFUNDED, in the same month
  (``payment_date`` is set when a payment completes and stays set through a refund, §4.4);
* ``net_revenue`` — ``gross_revenue - refunds``;
* ``completed_payment_count`` — how many COMPLETED payments made up the gross revenue.

The rows are grouped by ``revenue_month`` (the first day of the UTC month) and the
``policy_type`` of the payment's policy. A payment whose policy is not in ``silver.policies``
is an orphan (§8.3): it is excluded from the join, counted by PAY-004 in ``dq_results`` and
reported by the job, never joined against a guessed type.

Superseded by :mod:`processing.gold.monthly_revenue_v2`. Silver holds a payment's current
status, so a refunded payment is not COMPLETED any more: it is already missing from
``gross_revenue`` here, and ``refunds`` takes it off a second time. v1 stays published,
unchanged, next to v2 (§7.4).
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from processing.gold import terms

TABLE = "lake.gold.monthly_revenue"
TABLE_NAME = "monthly_revenue"
# The Silver tables the dataset reads; the DQ gate judges each of them (§8.5).
INPUTS = ("payment.payments", "policy.policies")
PARTITION: str | None = None
SNAPSHOT = False

# The published shape, in order. Money is decimal(18,2): wide enough for a month of revenue.
COLUMNS: tuple[tuple[str, str], ...] = (
    ("revenue_month", "date"),
    ("policy_type", "string"),
    ("completed_payment_count", "bigint"),
    ("gross_revenue", "decimal(18,2)"),
    ("refunds", "decimal(18,2)"),
    ("net_revenue", "decimal(18,2)"),
)
MONEY = "decimal(18,2)"


def _month(column: str) -> Column:
    """The UTC month of a timestamp, as the first day of that month."""
    return F.date_trunc("month", F.col(column)).cast("date").alias("revenue_month")


def build(payments: DataFrame, policies: DataFrame) -> DataFrame:
    """The dataset's rows: one per (revenue_month, policy_type)."""
    types = policies.select("policy_id", "policy_type")
    completed = (
        payments.filter(F.col("status") == "COMPLETED")
        .join(types, "policy_id", "inner")
        .select(_month("payment_date"), "policy_type", "amount")
        .groupBy("revenue_month", "policy_type")
        .agg(F.count("*").alias("completed_payment_count"), F.sum("amount").cast(MONEY).alias("gross_revenue"))
    )
    refunded = (
        payments.filter(F.col("status") == "REFUNDED")
        .join(types, "policy_id", "inner")
        .select(_month("payment_date"), "policy_type", "amount")
        .groupBy("revenue_month", "policy_type")
        .agg(F.sum("amount").cast(MONEY).alias("refunds"))
    )
    zero = F.lit(0).cast(MONEY)
    return (
        completed.join(refunded, ["revenue_month", "policy_type"], "full_outer")
        .select(
            "revenue_month",
            "policy_type",
            F.coalesce("completed_payment_count", F.lit(0)).cast("bigint").alias("completed_payment_count"),
            F.coalesce("gross_revenue", zero).alias("gross_revenue"),
            F.coalesce("refunds", zero).alias("refunds"),
        )
        .select(
            "revenue_month",
            "policy_type",
            "completed_payment_count",
            "gross_revenue",
            "refunds",
            (F.col("gross_revenue") - F.col("refunds")).cast(MONEY).alias("net_revenue"),
        )
    )


def excluded_payments(payments: DataFrame, policies: DataFrame) -> int:
    """Payments whose policy is not in Silver: left out of the metric, reported (§8.3, §7.4)."""
    return payments.join(policies.select("policy_id"), "policy_id", "left_anti").count()


def frame(spark, as_of: date) -> tuple[DataFrame, dict[str, int]]:
    """The rows and the job's exclusions, as every Gold dataset gives them to the publisher."""
    del as_of  # revenue is by the month money arrived; no as-of date in the definition
    payments, policies = terms.live(spark, "payments"), terms.silver(spark, "policies")
    return build(payments, policies), {"excluded_payments": excluded_payments(payments, policies)}
