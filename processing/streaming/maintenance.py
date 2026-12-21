"""Iceberg CDC Bronze maintenance: compaction, retention and safe snapshot expiry (spec §6.5, §6.6, ADR-003).

Run on demand or nightly under the ``maintenance`` storage identity (§6.1):

    SPARK_STORAGE_ROLE=MAINTENANCE docker compose --profile spark,catalog,lake run --rm spark \
        /opt/edl/processing/streaming/maintenance.py --tables all

Compaction uses Iceberg's ``rewrite_data_files`` procedure (operation ``replace``), which rewrites
many small streaming files into target-sized files without modifying any row content, preserving
append-only invariants. Retention then drops whole expired ``days(_ingested_at)`` partitions, the
only deletion a Bronze table allows (§6.6); its cutoff is a midnight, so Iceberg drops files from
the metadata and rewrites none. Snapshot expiry keeps at least 7 days (the Kafka retention period) so
``edl.stream-epoch`` idempotency checks always see recent epochs.
"""

from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from datetime import UTC, datetime, timedelta

from pyspark.sql import SparkSession

from ingestion import logs, metrics
from processing.streaming.common import VALID_TABLE

CDC_BRONZE_TABLES = (
    "lake.bronze.payments_cdc",
    "lake.bronze.policy_events",
)
TARGET_FILE_SIZE_BYTES = 134_217_728  # 128 MiB (§6.5)
KAFKA_RETENTION_DAYS = 7
RETENTION_DAYS = 90  # Bronze (§6.6)

log = logging.getLogger("processing.streaming.maintenance")


def drop_expired_days(spark: SparkSession, table: str, retention_days: int) -> int:
    """Drops the partitions of the days before the retention period; returns the rows they held."""
    if retention_days < KAFKA_RETENTION_DAYS:
        raise ValueError(f"retention must be at least {KAFKA_RETENTION_DAYS} days, not {retention_days}")
    first_kept = (datetime.now(UTC) - timedelta(days=int(retention_days))).strftime("%Y-%m-%d 00:00:00")
    expired = f"_ingested_at < TIMESTAMP '{first_kept}'"
    rows = spark.table(table).filter(expired).count()
    if rows:
        spark.sql(f"DELETE FROM {table} WHERE {expired}")
    return rows


def compact_table(
    spark: SparkSession,
    table: str,
    *,
    where: str | None = None,
    target_file_size_bytes: int = TARGET_FILE_SIZE_BYTES,
    expire_older_than_days: int = 7,
    retention_days: int = RETENTION_DAYS,
) -> dict:
    """Compact data files (``replace``), drop expired days, and expire old snapshots."""
    if not VALID_TABLE.match(table):
        raise ValueError(f"invalid table identifier: {table!r}")
    if not spark.catalog.tableExists(table):
        return {"table": table, "status": "SKIPPED", "reason": "table_not_found"}

    # Iceberg requires rewriting even single-file groups when min-input-files=1 isn't default; setting
    # min-input-files=2 collapses multi-file micro-batches into <= 10 target-sized files per partition.
    options_clause = (
        f"options => map('target-file-size-bytes', '{int(target_file_size_bytes)}', 'min-input-files', '2')"
    )
    where_clause = f", where => '{where}'" if where else ""
    rewritten = spark.sql(
        f"CALL lake.system.rewrite_data_files("
        f"table => '{table}', strategy => 'binpack'{where_clause}, {options_clause})"
    ).first()

    expired_rows = drop_expired_days(spark, table, retention_days)

    keep_days = max(int(expire_older_than_days), 7)
    cutoff = (datetime.now(UTC) - timedelta(days=keep_days)).strftime("%Y-%m-%d %H:%M:%S")
    expired = spark.sql(
        f"CALL lake.system.expire_snapshots(table => '{table}', older_than => TIMESTAMP '{cutoff}')"
    ).first()

    return {
        "table": table,
        "status": "OK",
        "rewritten_data_files": int(rewritten["rewritten_data_files_count"]) if rewritten else 0,
        "added_data_files": int(rewritten["added_data_files_count"]) if rewritten else 0,
        "expired_rows": expired_rows,
        "deleted_data_files_on_expiry": int(expired["deleted_data_files_count"]) if expired else 0,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Compact CDC Bronze Iceberg tables and expire old snapshots.")
    parser.add_argument("--tables", default="all", help="comma-separated Iceberg table names, or 'all'")
    parser.add_argument("--where", default=None, help="optional partition filter predicate for compaction")
    parser.add_argument("--keep-days", type=int, default=7, help="minimum snapshot retention in days (>= 7)")
    parser.add_argument(
        "--retention-days", type=int, default=RETENTION_DAYS, help="drop whole days older than this (>= 7)"
    )
    parser.add_argument("--pipeline-run-id", help="the orchestrator's run id, logged with each table")
    args = parser.parse_args(argv)

    logs.configure()
    targets = (
        list(CDC_BRONZE_TABLES)
        if args.tables.strip() == "all"
        else [t.strip() for t in args.tables.split(",") if t.strip()]
    )
    spark = SparkSession.builder.appName("edl-cdc-maintenance").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    began = time.monotonic()
    for table in targets:
        with logs.bind(
            pipeline=metrics.pipeline_name("maintenance", "bronze_cdc"),
            entity=table.rsplit(".", 1)[-1],
            pipeline_run_id=args.pipeline_run_id,
        ):
            result = compact_table(
                spark,
                table,
                where=args.where,
                expire_older_than_days=args.keep_days,
                retention_days=args.retention_days,
            )
            print(json.dumps(result, separators=(",", ":")), flush=True)
            logs.event(log, "maintenance_table", **result)
    metrics.record_pipeline(
        metrics.pipeline_name("maintenance", "bronze_cdc"),
        round(time.monotonic() - began, 3),
        stage="maintenance",
    )
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
