"""Publish a Gold dataset after the DQ gate passes (spec §7.4, §8.5).

    docker compose --profile spark,catalog,lake run --rm spark \
        /opt/edl/processing/gold/build.py --dataset monthly_revenue

The gate runs first and touches no table: if a Silver input is over the error rate, the job
prints `BLOCKED` and exits non-zero, and the previous Gold snapshot stays live. Otherwise the
dataset is recomputed in full and published with one `INSERT OVERWRITE`, which is one Iceberg
commit, so a reader never sees a half-built table (§7.4).

`--max-error-rate` is the gate threshold of §8.5: 0.05 by default, a share of rows.
"""

from __future__ import annotations

import argparse
import json
import sys
from types import ModuleType

from pyspark.sql import SparkSession

from ingestion.metadata.store import MetadataStore
from processing.common import paths, tables
from processing.gold import gate, monthly_revenue, monthly_revenue_v2

DATASETS: dict[str, ModuleType] = {
    "monthly_revenue": monthly_revenue,
    "monthly_revenue_v2": monthly_revenue_v2,
}


def share(value: str) -> float:
    """A share between 0 and 1 on the command line; a percentage in the message."""
    number = float(value)
    if not 0 <= number <= 1:
        raise argparse.ArgumentTypeError(f"must be between 0 and 1 (0.05 = 5%), not {value}")
    return number


def publish(dataset: ModuleType, *, spark: SparkSession, metadata: MetadataStore, max_error_rate: float) -> dict:
    """Gates, rebuilds and overwrites one dataset; returns the job's summary line."""
    rates = gate.check(metadata, dataset.INPUTS, threshold=max_error_rate)

    payments = spark.table("lake.silver.payments")
    policies = spark.table("lake.silver.policies")
    excluded = dataset.excluded_payments(payments, policies)
    frame = dataset.build(payments, policies).cache()
    try:
        rows = frame.count()
        columns = [name for name, _ in dataset.COLUMNS]
        spark.sql(
            tables.create_columns_sql(
                dataset.TABLE, dataset.COLUMNS, location=paths.table_location("gold", dataset.TABLE_NAME)
            )
        )
        frame.select(*columns).createOrReplaceTempView("gold_source")
        spark.sql(f"INSERT OVERWRITE {dataset.TABLE} SELECT {', '.join(columns)} FROM gold_source")
    finally:
        frame.unpersist()

    return {
        "dataset": dataset.TABLE_NAME,
        "status": "PUBLISHED",
        "rows": rows,
        "excluded_payments": excluded,
        "gate": [rate.json() for rate in rates],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="processing.gold.build",
        description="Publish a Gold dataset after the DQ gate (spec §7.4, §8.5).",
    )
    parser.add_argument("--dataset", required=True, choices=sorted(DATASETS))
    parser.add_argument(
        "--max-error-rate",
        type=share,
        default=gate.GATE_THRESHOLD,
        help=f"fail the gate above this share of rejected rows (default: {gate.GATE_THRESHOLD:.0%})",
    )
    args = parser.parse_args(argv)

    spark = SparkSession.builder.appName(f"edl-publish-{args.dataset}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    failed = False
    with MetadataStore() as metadata:
        try:
            summary = publish(
                DATASETS[args.dataset], spark=spark, metadata=metadata, max_error_rate=args.max_error_rate
            )
        except gate.GateError as err:
            failed = True
            print(json.dumps({"dataset": args.dataset, "status": "BLOCKED", "error": str(err)}))
        except Exception as err:  # noqa: BLE001 - the job reports every failure the same way
            failed = True
            print(json.dumps({"dataset": args.dataset, "status": "FAILED", "error": f"{type(err).__name__}: {err}"}))
        else:
            print(json.dumps(summary, default=str))
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
