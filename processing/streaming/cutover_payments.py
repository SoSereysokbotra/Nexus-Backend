"""One-time cutover of ``silver.payments`` from the batch path to CDC (spec §3.3, §5.2, ADR-005).

    SPARK_STORAGE_ROLE=STREAMING docker compose --profile spark,catalog,lake run --rm spark \
        /opt/edl/processing/streaming/cutover_payments.py

The two paths number a record's versions on different scales: a batch row by ``updated_at`` in
microseconds (about 1.7e15), a CDC row by its WAL position (about 1e8). The MERGE guard compares
them as numbers, so every batch row would beat every CDC event for ever, and payments would stop
changing in Silver with no error.

The cutover sets ``_source_version`` of the batch rows to 0, in one Iceberg commit. Any CDC event
then replaces them, starting with Debezium's initial snapshot, which holds every payment. The
table stays complete and readable throughout, so Gold can be built at any moment, and the commit
before it is the way back (time travel).

A row that is still at version 0 after the snapshot has been streamed is a payment the source
deleted before Debezium started: the batch path cannot see a hard delete (§4.1). ``--finish``
marks those rows ``_is_deleted``. Run it when the stream has caught up; if it runs too early, the
row's own CDC event sets the flag back.
"""

from __future__ import annotations

import argparse
import json
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from processing.silver.specs import SPECS
from processing.streaming.stream_payments_cdc import BATCH_VERSION_FLOOR

REBASED_VERSION = 0
# More leftovers than this means the snapshot has not been streamed yet, not that the source deleted them.
MAX_LEFTOVER_SHARE = 0.01


def rebase(spark: SparkSession, table: str) -> dict:
    """Puts every batch-versioned row below every CDC version; a second run finds none."""
    rows = spark.table(table).filter(F.col("_source_version") >= BATCH_VERSION_FLOOR).count()
    if rows:
        spark.sql(
            f"UPDATE {table} SET _source_version = {REBASED_VERSION} WHERE _source_version >= {BATCH_VERSION_FLOOR}"
        )
    return {"table": table, "action": "rebase", "rows": rows}


def finish(spark: SparkSession, table: str) -> dict:
    """Marks the payments no CDC event ever named as deleted at the source."""
    total = spark.table(table).count()
    leftover = spark.table(table).filter((F.col("_source_version") == REBASED_VERSION) & ~F.col("_is_deleted")).count()
    if leftover > total * MAX_LEFTOVER_SHARE:
        raise SystemExit(f"error: {leftover} of {total} rows have no CDC event yet; stream the Debezium snapshot first")
    if leftover:
        spark.sql(
            f"UPDATE {table} SET _is_deleted = true WHERE _source_version = {REBASED_VERSION} AND NOT _is_deleted"
        )
    return {"table": table, "action": "finish", "rows": leftover}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Move silver.payments from batch versions to CDC versions, once.")
    parser.add_argument("--finish", action="store_true", help="after the snapshot: mark rows CDC never saw as deleted")
    args = parser.parse_args(argv)

    table = SPECS["payments"].table
    spark = SparkSession.builder.appName("edl-cutover-payments").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    if not spark.catalog.tableExists(table):
        print(json.dumps({"table": table, "action": "none", "reason": "table_not_found"}))
        return 0
    print(json.dumps(finish(spark, table) if args.finish else rebase(spark, table)), flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
