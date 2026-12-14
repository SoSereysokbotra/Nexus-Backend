"""The benchmark workload in Pandas, on one machine: the same three results as ``spark_job.py``.

    docker run ... edl/spark:dev -m benchmarks.pandas_job --scale 1m   (run.py builds the command)

Money is summed as integer cents (``int64``), which is exact and what a careful Pandas job
does; ``decimal`` columns would become Python ``Decimal`` objects and run many times slower.
Prints one JSON line: the read time, each result's time, the total, the process's peak RSS
and the container's peak memory.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq

from benchmarks import common

PAYMENT_COLUMNS = ["payment_id", "policy_id", "customer_id", "amount", "due_date", "payment_date", "status"]


def cents(table: pa.Table, column: str) -> pa.Array:
    return pc.cast(pc.multiply(table[column], pa.scalar(100, pa.decimal128(3, 0))), pa.int64())


def read(s3, scale: str) -> tuple[pd.DataFrame, pd.DataFrame]:
    table = pq.read_table(common.data_path(scale, "payments"), filesystem=s3, columns=PAYMENT_COLUMNS)
    table = table.set_column(table.schema.get_field_index("amount"), "amount", cents(table, "amount"))
    payments = table.to_pandas(date_as_object=False)
    payments["status"] = payments["status"].astype("category")
    policies = pq.read_table(
        common.data_path(scale, "policies"), filesystem=s3, columns=["policy_id", "policy_type"]
    ).to_pandas()
    return payments, policies


def revenue(payments: pd.DataFrame, policies: pd.DataFrame) -> pd.DataFrame:
    paid = payments.loc[payments["status"].isin(common.RECEIVED), ["policy_id", "payment_date", "amount", "status"]]
    paid = paid.merge(policies, on="policy_id")
    paid["month"] = paid["payment_date"].dt.tz_localize(None).dt.to_period("M").dt.start_time.dt.date
    paid["refund"] = paid["amount"].where(paid["status"] == "REFUNDED", 0)
    result = (
        paid.groupby(["month", "policy_type"], observed=True)
        .agg(payments=("amount", "size"), gross=("amount", "sum"), refunds=("refund", "sum"))
        .reset_index()
    )
    result["net"] = result["gross"] - result["refunds"]
    return result


def overdue(payments: pd.DataFrame) -> pd.Series:
    return payments["status"].isin(common.UNPAID) & (payments["due_date"] < pd.Timestamp(common.AS_OF))


def delinquency(payments: pd.DataFrame, policies: pd.DataFrame) -> pd.DataFrame:
    late = payments.loc[overdue(payments), ["due_date", "amount"]]
    days = (pd.Timestamp(common.AS_OF) - late["due_date"]).dt.days
    late = late.assign(bucket=np.select([days <= 30, days <= 60, days <= 90], ["1-30", "31-60", "61-90"], "90+"))
    return late.groupby("bucket").agg(payments=("amount", "size"), amount=("amount", "sum")).reset_index()


def customer_payments(payments: pd.DataFrame, policies: pd.DataFrame) -> pd.DataFrame:
    status, amount = payments["status"], payments["amount"]
    return (
        payments.assign(
            lifetime_paid=amount.where(status == "COMPLETED", 0),
            outstanding=amount.where(status.isin(common.UNPAID), 0),
            overdue=amount.where(overdue(payments), 0),
            last_payment_at=payments["payment_date"].where(status.isin(common.RECEIVED)),
        )
        .groupby("customer_id")
        .agg(
            lifetime_paid=("lifetime_paid", "sum"),
            outstanding=("outstanding", "sum"),
            overdue=("overdue", "sum"),
            last_payment_at=("last_payment_at", "max"),
        )
        .reset_index()
    )


RESULTS = {"revenue": revenue, "delinquency": delinquency, "customer_payments": customer_payments}


def peak_rss() -> int | None:
    """This process's peak resident memory; the job runs in a Linux container."""
    if sys.platform == "win32":
        return None
    import resource

    return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024  # KiB on Linux


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scale", choices=common.SCALES, required=True)
    args = parser.parse_args()
    s3 = common.s3_filesystem(os.environ["S3_ENDPOINT"])

    work = time.monotonic()
    payments, policies = read(s3, args.scale)
    seconds = {"read": round(time.monotonic() - work, 2)}
    for name, compute in RESULTS.items():
        step = time.monotonic()
        pq.write_table(
            pa.Table.from_pandas(compute(payments, policies), preserve_index=False),
            f"{common.out_path('pandas', args.scale, name)}/part-00000.parquet",
            filesystem=s3,
        )
        seconds[name] = round(time.monotonic() - step, 2)

    report = {
        "engine": "pandas",
        "scale": args.scale,
        "work_seconds": round(time.monotonic() - work, 2),
        "steps": seconds,
        "process_peak_bytes": peak_rss(),
        "container_peak_bytes": common.cgroup_peak_bytes(),
        "versions": {"pandas": pd.__version__, "pyarrow": pa.__version__, "numpy": np.__version__},
    }
    print("BENCHMARK " + json.dumps(report), flush=True)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
