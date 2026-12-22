"""Report Silver and Gold state for the M6 Group 3 chaos tests (runs inside the Spark container).

Called from the host by ``tests/chaos/batch_support.py``:

    SPARK_STORAGE_ROLE=BATCH SPARK_MASTER=local[2] docker compose -p edl-chaos ... run --rm spark \
        /opt/edl/tests/chaos/batch_checks.py status --silver policies --gold claims_analytics

``status`` prints one JSON object. For each Silver table: the business rows (contract columns),
their count and checksum, the current snapshot and the snapshot count, the quarantine table's
row counts by status and the keys of its OPEN rows. For each Gold table: the row count, a content
checksum and its snapshots. Read-only.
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
from pyspark.sql import functions as F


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


def _snapshots(spark: SparkSession, table: str) -> list[dict[str, Any]]:
    rows = spark.sql(
        f"SELECT snapshot_id, operation, committed_at FROM {table}.snapshots ORDER BY committed_at"
    ).collect()
    return [{"snapshot_id": str(r["snapshot_id"]), "operation": r["operation"]} for r in rows]


def silver(spark: SparkSession, entity: str) -> dict[str, Any]:
    from ingestion import contracts
    from processing.silver.specs import SPECS

    spec = SPECS[entity]
    contract = contracts.load(spec.contract)
    columns = [column.name for column in contract.columns]
    if not spark.catalog.tableExists(spec.table):
        return {"exists": False, "count": 0, "rows": [], "columns": columns, "snapshots": []}
    rows = spark.table(spec.table).select(*columns).collect()
    rows = sorted(rows, key=lambda row: tuple(row[k] for k in contract.primary_key))
    business = [[row[name] for name in columns] for row in rows]
    snapshots = _snapshots(spark, spec.table)
    quarantine: dict[str, int] = {}
    open_keys: list[str] = []
    if spark.catalog.tableExists(spec.quarantine_table):
        table = spark.table(spec.quarantine_table)
        for row in table.groupBy("resolution_status").count().collect():
            quarantine[str(row["resolution_status"])] = int(row["count"])
        if len(contract.primary_key) == 1:
            # The rejected row is kept as JSON in `record`; its key says which source row it was.
            path = f"$.{contract.primary_key[0]}"
            keys = table.filter(F.col("resolution_status") == "OPEN").select(
                F.get_json_object("record", path).alias("key")
            )
            open_keys = sorted({str(row["key"]) for row in keys.collect() if row["key"] is not None})
    return {
        "exists": True,
        "count": len(rows),
        "checksum": _checksum(business),
        "columns": columns,
        "rows": [[_normalize(v) for v in row] for row in business],
        "snapshots": snapshots,
        "current_snapshot": snapshots[-1]["snapshot_id"] if snapshots else None,
        "quarantine": quarantine,
        "quarantine_open_keys": open_keys,
    }


def gold(spark: SparkSession, dataset: str) -> dict[str, Any]:
    from processing.gold.build import DATASETS

    module = DATASETS[dataset]
    table = module.TABLE
    if not spark.catalog.tableExists(table):
        return {"exists": False, "count": 0, "snapshots": []}
    columns = [name for name, _ in module.COLUMNS]
    rows = sorted(([row[c] for c in columns] for row in spark.table(table).select(*columns).collect()), key=str)
    snapshots = _snapshots(spark, table)
    return {
        "exists": True,
        "count": len(rows),
        "checksum": _checksum(rows),
        "snapshots": snapshots,
        "current_snapshot": snapshots[-1]["snapshot_id"] if snapshots else None,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Read Silver and Gold state for the M6 Group 3 chaos tests.")
    parser.add_argument("command", choices=("status",))
    parser.add_argument("--silver", default="", help="comma-separated Silver entities")
    parser.add_argument("--gold", default="", help="comma-separated Gold datasets")
    args = parser.parse_args(argv)

    spark = SparkSession.builder.appName("edl-chaos-batch-checks").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    try:
        result = {
            "silver": {name: silver(spark, name) for name in filter(None, args.silver.split(","))},
            "gold": {name: gold(spark, name) for name in filter(None, args.gold.split(","))},
        }
        print(json.dumps(result, default=str), flush=True)
    finally:
        spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
