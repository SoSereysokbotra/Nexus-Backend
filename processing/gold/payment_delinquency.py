"""gold.payment_delinquency: every overdue payment on a day, and how late it is (§7.4, Q5).

A daily snapshot: the rows of one ``as_of_date`` live in that day's partition, and a run
replaces only its own day, so yesterday's answer stays readable next to today's.

A payment is overdue if it is PENDING or FAILED and was due before ``as_of_date`` (§2.1 Q5).
No other table is joined, so no payment is left out as an orphan.
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from processing.gold import terms

TABLE_NAME = "payment_delinquency"
TABLE = f"lake.gold.{TABLE_NAME}"
INPUTS = ("payment.payments",)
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
)


def aging_bucket(days: str) -> Column:
    d = F.col(days)
    return F.when(d <= 30, "1-30").when(d <= 60, "31-60").when(d <= 90, "61-90").otherwise("90+")


def frame(spark, as_of: date) -> tuple[DataFrame, dict[str, int]]:
    day = F.lit(as_of)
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
    )
    return rows, {}
