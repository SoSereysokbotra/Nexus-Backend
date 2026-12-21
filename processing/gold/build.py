"""Publish Gold datasets after the DQ gate passes (spec §7.4, §7.4.1, §8.5).

    docker compose --profile spark,catalog,lake run --rm spark \
        /opt/edl/processing/gold/build.py --dataset all --as-of 2026-12-14

For each dataset the gate runs first and touches no table: if a Silver input is over the
error rate, the job prints `BLOCKED` for that dataset, the previous Gold snapshot stays live,
and the job exits non-zero after trying the rest. Otherwise the dataset is computed as of
``--as-of`` (default: today, UTC) and published in one Iceberg commit, so a reader never
sees a half-built table (§7.4):

* a full dataset replaces all its rows;
* a daily snapshot (``payment_delinquency``) replaces only its own ``as_of_date`` partition.

Every commit records the as-of date in the Iceberg snapshot summary (``edl.as-of-date``), so
the published table says which day it answers for. Every outcome, published or not, is also
logged in ``platform_meta.gold_publishes`` with the snapshot, the row count, the exclusions and
the reason for a refusal, which the Data API reads (§7.6).

`--max-error-rate` is the gate threshold of §8.5: 0.05 by default, a share of rows.

A dataset module gives the publisher its name, its Silver inputs, its columns, its
partitioning and ``frame(spark, as_of) -> (rows, exclusions)``; the definitions live in the
module and in ``processing.gold.terms``.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
import uuid
from datetime import UTC, date, datetime
from types import ModuleType

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from ingestion import logs, metrics
from ingestion.metadata.store import MetadataStore
from processing.common import paths, tables
from processing.gold import (
    claim_outcomes,
    claims_analytics,
    customer_360,
    gate,
    monthly_revenue,
    monthly_revenue_v2,
    payment_delinquency,
    policy_performance,
)
from processing.gold.publications import BLOCKED_PREFIX, outcome

# In the order `--dataset all` publishes them.
DATASETS: dict[str, ModuleType] = {
    "monthly_revenue": monthly_revenue,
    "monthly_revenue_v2": monthly_revenue_v2,
    "customer_360": customer_360,
    "claims_analytics": claims_analytics,
    "claim_outcomes": claim_outcomes,
    "policy_performance": policy_performance,
    "payment_delinquency": payment_delinquency,
}
AS_OF_PROPERTY = "snapshot-property.edl.as-of-date"

log = logging.getLogger("processing.gold")


def share(value: str) -> float:
    """A share between 0 and 1 on the command line; a percentage in the message."""
    number = float(value)
    if not 0 <= number <= 1:
        raise argparse.ArgumentTypeError(f"must be between 0 and 1 (0.05 = 5%), not {value}")
    return number


def publish(
    dataset: ModuleType,
    *,
    spark: SparkSession,
    metadata: MetadataStore,
    max_error_rate: float,
    as_of: date,
    full: bool = False,
) -> dict:
    """Gates, rebuilds and publishes one dataset; returns the job's summary line."""
    rates = gate.check(
        metadata, dataset.INPUTS, optional=getattr(dataset, "OPTIONAL_INPUTS", ()), threshold=max_error_rate
    )

    rows, excluded = (
        dataset.frame(spark, as_of, full=full)
        if getattr(dataset, "FREEZES_CLOSED", False)
        else dataset.frame(spark, as_of)
    )
    columns = [name for name, _ in dataset.COLUMNS]
    rows = rows.select(*columns).cache()
    try:
        count = rows.count()
        spark.sql(
            tables.create_columns_sql(
                dataset.TABLE,
                dataset.COLUMNS,
                location=paths.table_location("gold", dataset.TABLE_NAME),
                partition=dataset.PARTITION,
            )
        )
        added = tables.add_columns_sql(dataset.TABLE, dataset.COLUMNS, spark.table(dataset.TABLE).columns)
        if added:
            spark.sql(added)
        writer = rows.writeTo(dataset.TABLE).option(AS_OF_PROPERTY, as_of.isoformat())
        if dataset.SNAPSHOT:
            if count:
                writer.overwritePartitions()
            else:  # nothing overdue today: today's partition must be empty, while keeping edl.as-of-date
                writer.overwrite(F.col(dataset.PARTITION) == F.lit(as_of))
        else:
            writer.overwrite(F.lit(True))
    finally:
        rows.unpersist()

    return {
        "dataset": dataset.TABLE_NAME,
        "status": "PUBLISHED",
        "snapshot_id": current_snapshot(spark, dataset.TABLE),
        "as_of_date": as_of.isoformat(),
        "rows": count,
        "excluded": excluded,
        "gate": [rate.json() for rate in rates],
    }


def current_snapshot(spark: SparkSession, table: str) -> int:
    """The id of the snapshot the publish just committed."""
    row = spark.sql(f"SELECT snapshot_id FROM {table}.snapshots ORDER BY committed_at DESC LIMIT 1").first()
    if row is None:
        raise RuntimeError(f"{table} has no snapshot after the publish")
    return int(row[0])


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="processing.gold.build",
        description="Publish Gold datasets after the DQ gate (spec §7.4, §8.5).",
    )
    parser.add_argument("--dataset", required=True, choices=[*DATASETS, "all"])
    parser.add_argument(
        "--as-of",
        type=date.fromisoformat,
        default=None,
        help="the day the datasets answer for (default: today, UTC)",
    )
    parser.add_argument(
        "--max-error-rate",
        type=share,
        default=gate.GATE_THRESHOLD,
        help=f"fail the gate above this share of rejected rows (default: {gate.GATE_THRESHOLD:.0%})",
    )
    parser.add_argument(
        "--full",
        action="store_true",
        help="recompute closed months too (monthly_revenue_v2 freezes prior published months by default)",
    )
    parser.add_argument("--pipeline-run-id", help="the orchestrator's run id, logged with each outcome")
    args = parser.parse_args(argv)
    as_of = args.as_of or datetime.now(UTC).date()
    names = list(DATASETS) if args.dataset == "all" else [args.dataset]

    logs.configure()
    spark = SparkSession.builder.appName(f"edl-publish-{args.dataset}").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    failed = False
    job_id = uuid.uuid4().hex[:16]
    with MetadataStore() as metadata:
        for name in names:
            started_at = datetime.now(UTC)
            began = time.monotonic()
            summary, error = None, None
            table_name = DATASETS[name].TABLE_NAME
            with logs.bind(
                pipeline=metrics.pipeline_name("gold", table_name),
                entity=table_name,
                run_id=args.pipeline_run_id,
                pipeline_run_id=args.pipeline_run_id,
            ):
                try:
                    summary = publish(
                        DATASETS[name],
                        spark=spark,
                        metadata=metadata,
                        max_error_rate=args.max_error_rate,
                        as_of=as_of,
                        full=args.full,
                    )
                except gate.GateError as err:
                    failed = True
                    error = BLOCKED_PREFIX + str(err)
                    print(json.dumps({"dataset": name, "status": "BLOCKED", "error": str(err)}), flush=True)
                    logs.event(
                        log,
                        "gold_publish",
                        log_level=logging.WARNING,
                        job_id=job_id,
                        dataset=name,
                        status="BLOCKED",
                        error=str(err),
                    )
                except Exception as err:  # noqa: BLE001 - the job reports every failure the same way
                    failed = True
                    error = f"{type(err).__name__}: {err}"
                    print(json.dumps({"dataset": name, "status": "FAILED", "error": error}), flush=True)
                    logs.event(
                        log,
                        "gold_publish",
                        log_level=logging.ERROR,
                        job_id=job_id,
                        dataset=name,
                        status="FAILED",
                        error=error,
                    )
                else:
                    print(json.dumps(summary, default=str), flush=True)
                    logs.event(log, "gold_publish", job_id=job_id, **summary)
                    metrics.record_pipeline(
                        metrics.pipeline_name("gold", str(summary["dataset"])),
                        round(time.monotonic() - began, 3),
                        stage="gold",
                    )
                metadata.record_gold_publish(
                    outcome(
                        name,
                        job_id=job_id,
                        as_of=as_of,
                        started_at=started_at,
                        summary=summary,
                        error=error,
                        pipeline_run_id=args.pipeline_run_id,
                    )
                )
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
