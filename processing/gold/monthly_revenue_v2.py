"""gold.monthly_revenue_v2: the money received each month by policy type, refunds taken off once.

v1 (:mod:`processing.gold.monthly_revenue`) read §2.1 Q2 literally on a current-state table: a
payment that was completed and then refunded shows ``status = 'REFUNDED'`` in Silver, so it was
already missing from v1's gross, and v1's refunds took it off a second time. v2 counts every
payment that was received, and takes a refund off exactly once (§7.4: a changed definition is a
new dataset version, published next to v1):

* ``completed_payment_count`` — payments received in the month: ``status`` COMPLETED, or REFUNDED
  (a refund is only possible after the payment completed);
* ``gross_revenue`` — sum of their ``amount``;
* ``refunds`` — sum of ``amount`` of the REFUNDED ones among them;
* ``net_revenue`` — ``gross_revenue - refunds``: the money received in the month and kept.

The month is the UTC month of ``payment_date``, which is set when a payment completes and stays
set through a refund (§4.4). The source records no refund time, so a refund is counted in the
month its payment was received. Orphans (a payment whose policy is not in ``silver.policies``)
are excluded and reported, as in v1 (§8.3).
"""

from __future__ import annotations

from datetime import date

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from processing.gold import terms
from processing.gold.monthly_revenue import COLUMNS, INPUTS, MONEY, PARTITION, SNAPSHOT, _month, excluded_payments

TABLE = "lake.gold.monthly_revenue_v2"
TABLE_NAME = "monthly_revenue_v2"
RECEIVED = ("COMPLETED", "REFUNDED")
FREEZES_CLOSED = True

__all__ = ["COLUMNS", "INPUTS", "PARTITION", "SNAPSHOT", "TABLE", "TABLE_NAME", "build", "excluded_payments", "frame"]


def frame(spark, as_of: date, *, full: bool = False) -> tuple[DataFrame, dict[str, int]]:
    """The rows and the job's exclusions; preserves already-published closed months unless ``full`` (§7.4)."""
    payments, policies = terms.live(spark, "payments"), terms.silver(spark, "policies")
    computed = build(payments, policies)
    if not full and spark.catalog.tableExists(TABLE):
        cutoff = date(as_of.year, as_of.month, 1)
        existing = spark.table(TABLE)
        frozen_months = existing.select("revenue_month").filter(F.col("revenue_month") < F.lit(cutoff)).distinct()
        cols = [name for name, _ in COLUMNS]
        frozen = existing.join(frozen_months, "revenue_month", "inner").select(*cols)
        open_or_new = computed.join(frozen_months, "revenue_month", "left_anti").select(*cols)
        rows = frozen.unionByName(open_or_new)
    else:
        rows = computed
    return rows, {"excluded_payments": excluded_payments(payments, policies)}


def build(payments: DataFrame, policies: DataFrame) -> DataFrame:
    """The dataset's rows: one per (revenue_month, policy_type)."""
    refunded = F.col("status") == "REFUNDED"
    return (
        payments.filter(F.col("status").isin(*RECEIVED))
        .join(policies.select("policy_id", "policy_type"), "policy_id", "inner")
        .select(_month("payment_date"), "policy_type", "amount", refunded.alias("refunded"))
        .groupBy("revenue_month", "policy_type")
        .agg(
            F.count("*").cast("bigint").alias("completed_payment_count"),
            F.sum("amount").cast(MONEY).alias("gross_revenue"),
            F.coalesce(F.sum(F.when(F.col("refunded"), F.col("amount"))), F.lit(0)).cast(MONEY).alias("refunds"),
        )
        .withColumn("net_revenue", (F.col("gross_revenue") - F.col("refunds")).cast(MONEY))
        .select(*[name for name, _ in COLUMNS])
    )
