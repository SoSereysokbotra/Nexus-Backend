"""The benchmark workload on the Spark cluster: three Gold-shaped results from the payments.

    docker compose --profile spark run --rm spark /opt/edl/benchmarks/spark_job.py --scale 1m

Same definitions as ``pandas_job.py`` (README.md, "Workload"). Prints one JSON line: the
session start-up time, each result's time, the total, and the driver container's peak memory.
"""

from __future__ import annotations

import argparse
import json
import time

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from benchmarks import common


def lookup(types, join: str):
    """The policy-type side of the revenue join: as planned (auto), or broadcast by hint."""
    return F.broadcast(types) if join == "broadcast" else types


def results(payments, policies, join: str = "auto") -> dict:
    status, amount = F.col("status"), F.col("amount")
    received, unpaid = status.isin(*common.RECEIVED), status.isin(*common.UNPAID)
    as_of = F.lit(common.AS_OF)
    zero = F.lit(0).cast("decimal(12,2)")

    revenue = (
        payments.filter(received)
        .join(lookup(policies.select("policy_id", "policy_type"), join), "policy_id")
        .groupBy(F.trunc(F.to_date("payment_date"), "month").alias("month"), "policy_type")
        .agg(
            F.count("*").alias("payments"),
            F.sum("amount").alias("gross"),
            F.sum(F.when(status == "REFUNDED", amount).otherwise(zero)).alias("refunds"),
        )
        .withColumn("net", F.col("gross") - F.col("refunds"))
    )
    days = F.datediff(as_of, F.col("due_date"))
    delinquency = (
        payments.filter(unpaid & (F.col("due_date") < as_of))
        .withColumn(
            "bucket", F.when(days <= 30, "1-30").when(days <= 60, "31-60").when(days <= 90, "61-90").otherwise("90+")
        )
        .groupBy("bucket")
        .agg(F.count("*").alias("payments"), F.sum("amount").alias("amount"))
    )
    customer_payments = payments.groupBy("customer_id").agg(
        F.sum(F.when(status == "COMPLETED", amount).otherwise(zero)).alias("lifetime_paid"),
        F.sum(F.when(unpaid, amount).otherwise(zero)).alias("outstanding"),
        F.sum(F.when(unpaid & (F.col("due_date") < as_of), amount).otherwise(zero)).alias("overdue"),
        F.max(F.when(received, F.col("payment_date"))).alias("last_payment_at"),
    )
    return {"revenue": revenue, "delinquency": delinquency, "customer_payments": customer_payments}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scale", choices=common.SCALES, required=True)
    parser.add_argument(
        "--join",
        choices=("auto", "broadcast", "merge"),
        default="auto",
        help="the revenue join: Spark's choice, a broadcast hint, or sort-merge (no broadcast at all)",
    )
    parser.add_argument("--explain", action="store_true", help="print revenue's final plan instead of benchmarking")
    args = parser.parse_args()

    started = time.monotonic()
    spark = SparkSession.builder.appName(f"benchmark-{args.scale}").getOrCreate()
    session = time.monotonic() - started
    if args.join == "merge":
        spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
        spark.conf.set("spark.sql.adaptive.autoBroadcastJoinThreshold", "-1")

    work = time.monotonic()
    # Lazy, but it lists the files and reads their footers for the schema.
    payments = spark.read.parquet(f"s3a://{common.data_path(args.scale, 'payments')}")
    policies = spark.read.parquet(f"s3a://{common.data_path(args.scale, 'policies')}")
    seconds = {"read": round(time.monotonic() - work, 2)}
    frames = results(payments, policies, args.join)
    if args.explain:
        frames["revenue"].collect()  # the same query execution, so the adaptive plan is final
        frames["revenue"].explain(mode="formatted")
        spark.stop()
        return 0
    for name, frame in frames.items():
        step = time.monotonic()
        frame.write.mode("overwrite").parquet(f"s3a://{common.out_path('spark', args.scale, name)}")
        seconds[name] = round(time.monotonic() - step, 2)

    report = {
        "engine": "spark",
        "scale": args.scale,
        "join": args.join,
        "session_seconds": round(session, 2),
        "work_seconds": round(time.monotonic() - work, 2),
        "steps": seconds,
        "driver_peak_bytes": common.cgroup_peak_bytes(),
        "conf": {
            key: spark.conf.get(key)
            for key in (
                "spark.master",
                "spark.driver.memory",
                "spark.executor.memory",
                "spark.sql.shuffle.partitions",
                "spark.sql.adaptive.enabled",
                "spark.sql.autoBroadcastJoinThreshold",
            )
        },
    }
    spark.stop()
    print("BENCHMARK " + json.dumps(report), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
