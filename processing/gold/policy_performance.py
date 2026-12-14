"""gold.policy_performance: how each type of insurance does, month by month (§7.4).

The columns are defined in spec §7.4.1. Every month from the first month with coverage to the
month of ``as_of`` gets a row per policy type, also a month with no activity, so a series has
no gaps.

Earned premium is summed exactly and divided once per row: ``sum(annual premium × days) /
365``, so the result is the same however the rows are split across executors.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.gold import terms

TABLE_NAME = "policy_performance"
TABLE = f"lake.gold.{TABLE_NAME}"
INPUTS = ("policy.policies", "claims.claims")
PARTITION: str | None = None
SNAPSHOT = False

COLUMNS: tuple[tuple[str, str], ...] = (
    ("month", "date"),
    ("policy_type", "string"),
    ("active_policies", "bigint"),
    ("new_policies", "bigint"),
    ("lapsed_policies", "bigint"),
    ("premium_written", terms.MONEY),
    ("premium_earned", terms.MONEY),
    ("claims_paid", terms.MONEY),
    ("loss_ratio", terms.RATIO),
)


def frame(spark, as_of: date) -> tuple[DataFrame, dict[str, int]]:
    policies = terms.with_coverage(terms.live(spark, "policies"), as_of).withColumn("annual", terms.annual_premium())
    covered = policies.filter(F.col("coverage_start").isNotNull())

    first = covered.agg(F.min(terms.month("coverage_start"))).first()[0]
    last = date(as_of.year, as_of.month, 1)
    months = spark.sql(f"SELECT explode(sequence(DATE'{first}', DATE'{last}', INTERVAL 1 MONTH)) AS month").withColumn(
        "month_end", F.last_day("month")
    )
    grid = months.crossJoin(policies.select("policy_type").distinct())

    in_force = (
        covered.join(
            months,
            (F.col("coverage_start") <= F.col("month_end")) & (F.col("coverage_end") >= F.col("month")),
        )
        .withColumn(
            "days",
            F.datediff(F.least("coverage_end", "month_end"), F.greatest("coverage_start", "month")) + 1,
        )
        .groupBy("month", "policy_type")
        .agg(
            F.count("*").alias("active_policies"),
            (F.sum(F.col("annual") * F.col("days")) / 365).cast(terms.MONEY).alias("premium_earned"),
        )
    )
    new = (
        policies.filter(F.col("status") != "PENDING")
        .groupBy(terms.month("start_date").alias("month"), "policy_type")
        .agg(F.count("*").alias("new_policies"), F.sum("annual").cast(terms.MONEY).alias("premium_written"))
    )
    lapsed = (
        policies.filter(F.col("status") == "LAPSED")
        .groupBy(terms.month("updated_at").alias("month"), "policy_type")
        .agg(F.count("*").alias("lapsed_policies"))
    )

    claims = terms.live(spark, "claims").select("claim_id", "policy_id", "approved_amount")
    types = terms.silver(spark, "policies").select("policy_id", "policy_type")
    paid_events = (
        terms.silver(spark, "claim_status_events")
        .filter(F.col("status") == "PAID")
        .groupBy("claim_id")
        .agg(F.min("changed_at").alias("paid_at"))
        .join(claims, "claim_id")
    )
    paid = (
        paid_events.join(types, "policy_id", "inner")
        .groupBy(terms.month("paid_at").alias("month"), "policy_type")
        .agg(F.sum("approved_amount").cast(terms.MONEY).alias("claims_paid"))
    )

    zero = F.lit(0).cast(terms.MONEY)
    key = ["month", "policy_type"]
    rows = (
        grid.join(in_force, key, "left")
        .join(new, key, "left")
        .join(lapsed, key, "left")
        .join(paid, key, "left")
        .select(
            "month",
            "policy_type",
            F.coalesce("active_policies", F.lit(0)).cast("bigint").alias("active_policies"),
            F.coalesce("new_policies", F.lit(0)).cast("bigint").alias("new_policies"),
            F.coalesce("lapsed_policies", F.lit(0)).cast("bigint").alias("lapsed_policies"),
            F.coalesce("premium_written", zero).alias("premium_written"),
            F.coalesce("premium_earned", zero).alias("premium_earned"),
            F.coalesce("claims_paid", zero).alias("claims_paid"),
        )
        .withColumn(
            "loss_ratio",
            F.when(F.col("premium_earned") != 0, (F.col("claims_paid") / F.col("premium_earned")).cast(terms.RATIO)),
        )
    )
    excluded = {"orphan_paid_claims": paid_events.join(types, "policy_id", "left_anti").count()}
    return rows, excluded
