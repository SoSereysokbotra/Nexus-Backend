"""gold.claim_outcomes: one row per claim, the detail behind claims_analytics (§7.4, §7.6).

``claims_analytics`` holds one row per filing month, policy type and claim type. A rate or a
percentile over several of those rows cannot be computed from them, so the Data API computes
its totals (all types together, or one type over many months) from this table instead (§7.6,
A3). Every column uses the same terms as ``claims_analytics``, so a total over one group
equals that group's row. It holds no personal data: no customer, no free text.

Claims on a policy Silver does not have are orphans, left out and counted (§8.3), as in
``claims_analytics``.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.gold import terms

TABLE_NAME = "claim_outcomes"
TABLE = f"lake.gold.{TABLE_NAME}"
INPUTS = ("claims.claims", "policy.policies")
PARTITION: str | None = "filed_month"
SNAPSHOT = False

COLUMNS: tuple[tuple[str, str], ...] = (
    ("claim_id", "string"),
    ("filed_month", "date"),
    ("policy_type", "string"),
    ("claim_type", "string"),
    ("claim_amount", terms.MONEY),
    ("approved_amount", terms.MONEY),
    ("is_decided", "boolean"),
    ("is_approved", "boolean"),
    # Unrounded, so a percentile over any set of claims matches claims_analytics exactly.
    ("processing_days", "double"),
    ("is_open", "boolean"),
)


def frame(spark, as_of: date) -> tuple[DataFrame, dict[str, int]]:
    del as_of  # as in claims_analytics: the claim definitions of §7.4.1 need no as-of date
    claims = terms.live(spark, "claims")
    types = terms.silver(spark, "policies").select("policy_id", "policy_type")
    status = F.col("status")
    rows = claims.join(types, "policy_id", "inner").select(
        F.col("claim_id").cast("string").alias("claim_id"),
        terms.month("filed_at").alias("filed_month"),
        "policy_type",
        "claim_type",
        F.col("claim_amount").cast(terms.MONEY).alias("claim_amount"),
        F.coalesce(F.col("approved_amount"), F.lit(0)).cast(terms.MONEY).alias("approved_amount"),
        status.isin(*terms.DECIDED).alias("is_decided"),
        status.isin(*terms.APPROVALS).alias("is_approved"),
        terms.processing_days().alias("processing_days"),
        F.col("closed_at").isNull().alias("is_open"),
    )
    excluded = {"orphan_claims": claims.join(types, "policy_id", "left_anti").count()}
    return rows, excluded
