"""gold.payment_delinquency: every overdue payment on a day, and how late it is (§7.4, Q5).

A daily snapshot: the rows of one ``as_of_date`` live in that day's partition, and a run
replaces only its own day, so yesterday's answer stays readable next to today's.

A payment is overdue if it is PENDING or FAILED and was due before ``as_of_date`` (§2.1 Q5).
``policy_type`` is looked up in every Silver policy, as for revenue, so the Data API can filter
by it (§7.6). The lookup never drops a payment: one whose policy is not in Silver keeps a null
type, so every overdue payment is still listed and no orphan is excluded. The column came after
the first published days; those days' rows have it null.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from processing.gold import terms

TABLE_NAME = "payment_delinquency"
TABLE = f"lake.gold.{TABLE_NAME}"
INPUTS = ("payment.payments", "policy.policies")
PARTITION: str | None = "as_of_date"
SNAPSHOT = True

COLUMNS: tuple[tuple[str, str], ...] = (
    ("as_of_date", "date"),
    ("customer_id", "bigint"),
    ("policy_id", "bigint"),
    ("payment_id", "bigint"),
    ("amount", terms.MONEY),
    ("days_overdue", "int"),
    ("aging_bucket", "string"),
    ("policy_type", "string"),  # added in M6, so it is last (§7.4: an added column is not a new version)
)


def aging_bucket(days: str) -> Column:
    d = F.col(days)
    return F.when(d <= 30, "1-30").when(d <= 60, "31-60").when(d <= 90, "61-90").otherwise("90+")


def frame(spark, as_of: date) -> tuple[DataFrame, dict[str, int]]:
    day = F.lit(as_of)
    types = terms.silver(spark, "policies").select("policy_id", "policy_type")
    rows = (
        terms.live(spark, "payments")
        .filter(F.col("status").isin(*terms.UNPAID) & (F.col("due_date") < day))
        .select(
            day.alias("as_of_date"),
            "customer_id",
            "policy_id",
            "payment_id",
            F.col("amount").cast(terms.MONEY).alias("amount"),
            F.datediff(day, F.col("due_date")).cast("int").alias("days_overdue"),
        )
        .withColumn("aging_bucket", aging_bucket("days_overdue"))
        .join(types, "policy_id", "left")
    )
    return rows, {}
