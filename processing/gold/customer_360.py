"""gold.customer_360: one row per customer, everything the business knows about them (§7.4).

The columns are defined in spec §7.4.1. Payments and claims are matched on their own
``customer_id`` (it is denormalized at the source, §4.4); one whose customer is not in
Silver has nobody to belong to, so it is left out and counted (§8.3).
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from processing.gold import terms

TABLE_NAME = "customer_360"
TABLE = f"lake.gold.{TABLE_NAME}"
INPUTS = ("crm.customers", "external.country_region", "policy.policies", "payment.payments", "claims.claims")
PARTITION: str | None = None
SNAPSHOT = False

COLUMNS: tuple[tuple[str, str], ...] = (
    ("customer_id", "bigint"),
    ("full_name", "string"),
    ("email_masked", "string"),
    ("country_code", "string"),
    ("region", "string"),
    ("active_policy_count", "bigint"),
    ("total_annual_premium", terms.MONEY),
    ("lifetime_paid", terms.MONEY),
    ("outstanding_amount", terms.MONEY),
    ("overdue_amount", terms.MONEY),
    ("claim_count", "bigint"),
    ("total_claimed", terms.MONEY),
    ("last_payment_at", "timestamp"),
    ("is_active_customer", "boolean"),
)


def email_masked() -> Column:
    """The first character of the local part, ``***``, ``@`` and the domain; null stays null."""
    email = F.col("email")
    return F.when(
        email.isNotNull(), F.concat(F.substring(email, 1, 1), F.lit("***@"), F.substring_index(email, "@", -1))
    )


def frame(spark, as_of: date) -> tuple[DataFrame, dict[str, int]]:
    customers = terms.live(spark, "customers")
    regions = terms.live(spark, "country_region").select("country_code", "region")
    policies = terms.live(spark, "policies")
    payments = terms.live(spark, "payments")
    claims = terms.live(spark, "claims")
    zero = F.lit(0).cast(terms.MONEY)

    active = (
        policies.filter(terms.active_on(as_of))
        .groupBy("customer_id")
        .agg(
            F.count("*").alias("active_policy_count"),
            F.sum(terms.annual_premium()).cast(terms.MONEY).alias("total_annual_premium"),
        )
    )
    unpaid = F.col("status").isin(*terms.UNPAID)
    paid = payments.groupBy("customer_id").agg(
        F.sum(F.when(F.col("status") == "COMPLETED", F.col("amount"))).alias("lifetime_paid"),
        F.sum(F.when(unpaid, F.col("amount"))).alias("outstanding_amount"),
        F.sum(F.when(unpaid & (F.col("due_date") < F.lit(as_of)), F.col("amount"))).alias("overdue_amount"),
        F.max(F.when(F.col("status").isin(*terms.RECEIVED), F.col("payment_date"))).alias("last_payment_at"),
    )
    claimed = claims.groupBy("customer_id").agg(
        F.count("*").alias("claim_count"), F.sum("claim_amount").alias("total_claimed")
    )

    rows = (
        customers.join(regions, "country_code", "left")
        .join(active, "customer_id", "left")
        .join(paid, "customer_id", "left")
        .join(claimed, "customer_id", "left")
        .select(
            "customer_id",
            F.concat_ws(" ", "first_name", "last_name").alias("full_name"),
            email_masked().alias("email_masked"),
            "country_code",
            "region",
            F.coalesce("active_policy_count", F.lit(0)).cast("bigint").alias("active_policy_count"),
            F.coalesce("total_annual_premium", zero).cast(terms.MONEY).alias("total_annual_premium"),
            F.coalesce("lifetime_paid", zero).cast(terms.MONEY).alias("lifetime_paid"),
            F.coalesce("outstanding_amount", zero).cast(terms.MONEY).alias("outstanding_amount"),
            F.coalesce("overdue_amount", zero).cast(terms.MONEY).alias("overdue_amount"),
            F.coalesce("claim_count", F.lit(0)).cast("bigint").alias("claim_count"),
            F.coalesce("total_claimed", zero).cast(terms.MONEY).alias("total_claimed"),
            "last_payment_at",
            (F.coalesce("active_policy_count", F.lit(0)) >= 1).alias("is_active_customer"),
        )
    )
    known = customers.select("customer_id")
    excluded = {
        "orphan_payments": payments.join(known, "customer_id", "left_anti").count(),
        "orphan_claims": claims.join(known, "customer_id", "left_anti").count(),
    }
    return rows, excluded
