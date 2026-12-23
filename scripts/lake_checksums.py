"""Row count and a content checksum of every Silver and Gold table, as Spark reads them (M7, ADR-027).

    docker compose --profile spark,catalog,lake run --rm spark /opt/edl/scripts/lake_checksums.py

``scripts/run_hdfs.py`` runs it once on the object-store lake and once on the HDFS lake, and
compares the two. The checksum is the sum of a 64-bit hash of every row, so it does not depend
on row order or on how the rows are split into files. ``quarantined_at`` is left out: it records
when a row was last written, by design (as in ``tests/e2e/test_rerun_idempotency.py``).

Prints one line, ``LAKE_CHECKSUMS {json}``, mapping ``schema.table`` to rows and checksum.
"""

from __future__ import annotations

import json
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

SCHEMAS = ("silver", "gold")
WRITE_TIME_COLUMNS = {"quarantine_": ("quarantined_at",)}
MARKER = "LAKE_CHECKSUMS"


def skipped(table: str) -> set[str]:
    return {column for prefix, columns in WRITE_TIME_COLUMNS.items() if table.startswith(prefix) for column in columns}


def main() -> int:
    spark = SparkSession.builder.appName("edl-lake-checksums").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    result: dict[str, dict[str, object]] = {}
    for schema in SCHEMAS:
        for row in spark.sql(f"SHOW TABLES IN lake.{schema}").collect():
            table = row["tableName"]
            frame = spark.table(f"lake.{schema}.{table}")
            columns = [F.col(f"`{name}`") for name in frame.columns if name not in skipped(table)]
            digest = F.xxhash64(*columns).cast("decimal(38,0)")
            count, total = frame.agg(F.count(F.lit(1)), F.sum(digest)).first()
            result[f"{schema}.{table}"] = {"rows": int(count), "checksum": str(total)}
    print(f"{MARKER} {json.dumps(result, sort_keys=True)}", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
