"""Report the streaming state for the M6 Group 2 chaos tests (runs inside the Spark container).

Called from the host by ``tests/chaos/chaos_support.py``:

    SPARK_STORAGE_ROLE=STREAMING SPARK_MASTER=local[2] docker compose -p edl-chaos ... run --rm spark \
        /opt/edl/tests/chaos/stream_checks.py status --dlq-name payments_cdc

``status`` prints one JSON object: Silver ``payments`` business rows and checksum, Bronze CDC
count and snapshot operations, the DLQ entries and the replay ledger. ``policy-status`` prints
the Silver and Bronze policy event ids, the quarantine count and the DLQ. Both are read-only.
``prepare`` (run once as Spark batch) creates the Iceberg namespaces and an empty
``silver.policies`` for a stack that runs only the payments stream.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import sys
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql.utils import AnalysisException

SYNTHETIC_PAYMENT_ID_FLOOR = 9_000_000  # the same floor as tests/chaos/stream_support.py


def _normalize(value: Any) -> Any:
    if isinstance(value, datetime):
        aware = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
        return aware.isoformat(timespec="microseconds")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    return value


def _checksum(rows: list[list[Any]]) -> str:
    payload = json.dumps([[_normalize(v) for v in row] for row in rows], separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def silver_payments(spark: SparkSession) -> dict[str, Any]:
    from ingestion import contracts

    contract = contracts.load("payment.payments")
    columns = [column.name for column in contract.columns]
    table = "lake.silver.payments"
    if not spark.catalog.tableExists(table):
        return {"count": 0, "checksum": _checksum([]), "rows": [], "columns": columns}
    frame = spark.table(table)
    selected = [*columns, "_source_version", "_is_deleted"]
    rows = sorted(frame.select(*selected).collect(), key=lambda row: row["payment_id"])
    business = [[row[name] for name in columns] for row in rows]
    output = []
    for row in rows:
        item = {name: _normalize(row[name]) for name in columns}
        item["_source_version"] = row["_source_version"]
        item["_is_deleted"] = row["_is_deleted"]
        output.append(item)
    return {"count": len(rows), "checksum": _checksum(business), "rows": output, "columns": columns}


def bronze_payments(spark: SparkSession) -> dict[str, Any]:
    table = "lake.bronze.payments_cdc"
    if not spark.catalog.tableExists(table):
        return {"count": 0, "snapshots": 0, "operations": [], "synthetic_rows": {}}
    frame = spark.table(table)
    count = frame.count()
    snapshots = spark.sql(f"SELECT operation FROM {table}.snapshots ORDER BY committed_at").collect()
    operations = [row["operation"] for row in snapshots]
    # Rows of the payments the chaos tests send straight to Kafka (ids from 9,000,000).
    synthetic = frame.filter(f"payment_id >= {SYNTHETIC_PAYMENT_ID_FLOOR}").groupBy("payment_id").count().collect()
    return {
        "count": count,
        "snapshots": len(operations),
        "operations": operations,
        "synthetic_rows": {str(row["payment_id"]): row["count"] for row in synthetic},
    }


def dlq_entries(spark: SparkSession, dlq_name: str) -> list[dict[str, Any]]:
    from processing.streaming import common

    path = common.dlq_path(dlq_name)
    try:
        frame = spark.read.parquet(path)
    except AnalysisException:
        return []
    rows = frame.collect()
    entries = []
    for row in sorted(rows, key=lambda r: (str(r["stream"]), str(r["epoch"]), int(r["partition"]), int(r["offset"]))):
        data = row.asDict(recursive=False)
        raw_bytes = data.pop("raw_bytes", None)
        entries.append(
            {
                **{key: _normalize(value) for key, value in data.items()},
                "raw_bytes_len": None if raw_bytes is None else len(bytes(raw_bytes)),
            }
        )
    return entries


def replay_ledger(spark: SparkSession, dlq_name: str) -> list[dict[str, Any]]:
    from processing.streaming import replay_dlq

    path = replay_dlq.replay_ledger_path(dlq_name)
    try:
        rows = spark.read.parquet(path).collect()
    except AnalysisException:
        return []
    entries = ({key: _normalize(value) for key, value in row.asDict().items()} for row in rows)
    return sorted(entries, key=lambda r: r["record_id"])


def policy_events(spark: SparkSession) -> dict[str, Any]:
    """Silver and Bronze policy events by event_id, the quarantine count and the DLQ (Group 2b F12)."""
    result: dict[str, Any] = {}
    for layer, table in (("silver", "lake.silver.policy_events"), ("bronze", "lake.bronze.policy_events")):
        if not spark.catalog.tableExists(table):
            result[layer] = {"count": 0, "event_ids": []}
            continue
        ids = [row["event_id"] for row in spark.table(table).select("event_id").collect()]
        result[layer] = {"count": len(ids), "event_ids": sorted(ids)}
    quarantine = "lake.silver.quarantine_policy_events"
    result["quarantine_count"] = spark.table(quarantine).count() if spark.catalog.tableExists(quarantine) else 0
    result["dlq"] = dlq_entries(spark, "policy_events")
    return result


def prepare(spark: SparkSession) -> dict[str, Any]:
    """Iceberg namespaces and an empty ``silver.policies``, so the payments stream can run alone.

    PAY-004 counts payments whose policy is missing from ``silver.policies`` and refuses to run
    without the table; Group 2a builds no policies, so every payment is an orphan (a warning).
    """
    from ingestion import contracts
    from processing.common import paths
    from processing.silver import loader
    from processing.silver.specs import SPECS
    from scripts.init_iceberg import NAMESPACES

    for namespace, env in NAMESPACES.items():
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS lake.{namespace} LOCATION '{paths.layer(env)}/'")
    spec = SPECS["policies"]
    loader._ensure_table(spark, spec, contracts.load(spec.contract))
    return {"namespaces": sorted(NAMESPACES), "tables": [spec.table]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read streaming state for the M6 chaos tests.")
    parser.add_argument("command", choices=("status", "policy-status", "prepare"))
    parser.add_argument("--dlq-name", default="payments_cdc")
    args = parser.parse_args(argv)

    spark = SparkSession.builder.appName("edl-chaos-stream-checks").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        if args.command == "prepare":
            print(json.dumps(prepare(spark)), flush=True)
        elif args.command == "policy-status":
            print(json.dumps(policy_events(spark), default=str), flush=True)
        elif args.command == "status":
            result = {
                "silver": silver_payments(spark),
                "bronze": bronze_payments(spark),
                "dlq": {args.dlq_name: dlq_entries(spark, args.dlq_name)},
                "replay_ledger": replay_ledger(spark, args.dlq_name),
            }
            print(json.dumps(result, default=str), flush=True)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
