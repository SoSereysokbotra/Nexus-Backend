"""gold.claims_analytics: claims by filing month, policy type and claim type (§7.4, Q3, Q4).

The columns are defined in spec §7.4.1. The policy type is the claim's policy's, looked up in
every Silver policy (a deleted policy still has a type); a claim whose policy is not in
Silver is an orphan, left out and counted (§8.3).
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.gold import terms

TABLE_NAME = "claims_analytics"
TABLE = f"lake.gold.{TABLE_NAME}"
INPUTS = ("claims.claims", "policy.policies")
PARTITION: str | None = "filed_month"
SNAPSHOT = False

COLUMNS: tuple[tuple[str, str], ...] = (
    ("filed_month", "date"),
    ("policy_type", "string"),
    ("claim_type", "string"),
    ("claim_count", "bigint"),
    ("total_claimed", terms.MONEY),
    ("total_approved", terms.MONEY),
    ("approval_rate", terms.RATIO),
    ("avg_processing_days", terms.DAYS),
    ("p50_processing_days", terms.DAYS),
    ("p90_processing_days", terms.DAYS),
    ("open_claims", "bigint"),
)


def frame(spark, as_of: date) -> tuple[DataFrame, dict[str, int]]:
    del as_of  # the definitions of §7.4.1 for claims need no as-of date
    claims = terms.live(spark, "claims")
    types = terms.silver(spark, "policies").select("policy_id", "policy_type")
    status = F.col("status")
    rows = (
        claims.join(types, "policy_id", "inner")
        .select(
            terms.month("filed_at").alias("filed_month"),
            "policy_type",
            "claim_type",
            "claim_amount",
            "approved_amount",
            "closed_at",
            status.isin(*terms.APPROVALS).cast("int").alias("approved"),
            status.isin(*terms.DECIDED).cast("int").alias("decided"),
            terms.processing_days().alias("processing_days"),
        )
        .groupBy("filed_month", "policy_type", "claim_type")
        .agg(
            F.count("*").cast("bigint").alias("claim_count"),
            F.sum("claim_amount").cast(terms.MONEY).alias("total_claimed"),
            F.coalesce(F.sum("approved_amount"), F.lit(0)).cast(terms.MONEY).alias("total_approved"),
            terms.share(F.sum("approved"), F.sum("decided")).alias("approval_rate"),
            F.avg("processing_days").cast(terms.DAYS).alias("avg_processing_days"),
            F.expr("percentile(processing_days, 0.5)").cast(terms.DAYS).alias("p50_processing_days"),
            F.expr("percentile(processing_days, 0.9)").cast(terms.DAYS).alias("p90_processing_days"),
            F.count(F.when(F.col("closed_at").isNull(), 1)).cast("bigint").alias("open_claims"),
        )
    )
    excluded = {"orphan_claims": claims.join(types, "policy_id", "left_anti").count()}
    return rows, excluded
