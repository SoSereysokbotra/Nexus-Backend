"""The M2 lake checks: idempotent MERGE, any input order, full rebuild from Bronze (§18 M2).

Runs inside the Spark container, because it needs Spark and the lake; the pytest module next
to it drives that, so `pytest -m integration tests/integration/processing` works from the host.

    docker compose --profile spark,catalog,lake run --rm spark \
        /opt/edl/tests/integration/processing/silver_checks.py --tables policies,claims

What each table is judged on:

* **rebuild-equals-incremental** — a full rebuild from every Bronze batch produces the same
  rows as the incremental runs that are already in the table (§7.3);
* **merge-idempotent** — a second rebuild changes nothing, row counts and content checksum
  included (§10.1);
* **reverse-apply-order** — the batches applied one at a time, newest first, to a scratch
  table give the same business state as the table the forward-order runs built (§7.1, §18 M2);
* **shuffle-input** — the standardization sees the same rows in a different physical order and
  produces the same result, which is what makes the dedupe order-independent (§5.3).

The scratch table is dropped (and purged) again, so the catalog holds only real tables. Every
child table a spec derives is compared along with it. Prints one JSON line per check and exits
non-zero if any failed.

Why reverse-apply-order compares the business columns only: an overlapping extract window can
deliver the same record version in two batches, twice. Both copies carry the same business
values and the same ``_source_version`` — ``_record_id`` is a hash of the identity and the
version (§5.3) — so which copy represents the row can only differ in the §7.1 delivery columns
(``_first_seen_at``, ``_last_updated_at``, ``_last_batch_id``). Under the ``_source_version``
guard the row keeps the copy that reached Silver first, which depends on the order the batches
are applied, and that is exactly what the delivery columns record. The check therefore compares
the business state and *reports* how many rows differ in the delivery columns, so a real
difference cannot hide behind the explanation.
"""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ingestion import contracts
from ingestion.metadata.store import MetadataStore
from processing.common import tables
from processing.common.dq import engine
from processing.common.dq import rules as dq_rules
from processing.common.dq.engine import ERROR_OK
from processing.silver import loader
from processing.silver.specs import SPECS

SEED = 20261214
# Which §7.1 columns record where a row came from, rather than what it says.
DELIVERY_COLUMNS = ("_first_seen_at", "_last_updated_at", "_last_batch_id")


def checksum(df: DataFrame) -> dict[str, Any]:
    """Row count and an order-independent content hash over every column (§10.1).

    Each row becomes one 64-bit xxhash of all its columns; the hashes are summed, so the
    result cannot depend on the order of the rows or on how they are partitioned.
    """
    text = F.concat_ws("\u0001", *[F.coalesce(F.col(name).cast("string"), F.lit(r"\N")) for name in df.columns])
    row = df.select(
        F.count("*").alias("rows"),
        F.sum(F.xxhash64(text).cast("decimal(38,0)")).alias("hash"),
    ).first()
    return {"rows": int(row["rows"]), "hash": f"{int(row['hash'] or 0) & 0xFFFFFFFFFFFFFFFF:016x}"}


def table_checksum(spark: SparkSession, table: str, columns: list[str] | None = None) -> dict[str, Any]:
    frame = spark.table(table)
    return checksum(frame.select(*columns) if columns else frame)


def compare(check: str, expected: dict, actual: dict) -> dict[str, Any]:
    return {
        "check": check,
        "status": "PASSED" if expected == actual else "FAILED",
        "expected": expected,
        "actual": actual,
    }


def check_rebuild(spark: SparkSession, metadata: MetadataStore, name: str) -> list[dict[str, Any]]:
    """A full rebuild must reproduce the incremental result, and repeating it must not move anything."""
    spec = SPECS[name]
    derived = [child.table_name for child in spec.derived]
    tables_of_interest = [spec.table_name, *derived]

    def current() -> dict[str, dict]:
        return {table: table_checksum(spark, f"lake.silver.{table}") for table in tables_of_interest}

    before = current()
    loader.build(spec, spark=spark, metadata=metadata, full=True)
    rebuilt = current()
    loader.build(spec, spark=spark, metadata=metadata, full=True)
    again = current()
    return [
        compare(f"{name}/rebuild-equals-incremental", before, rebuilt),
        compare(f"{name}/merge-idempotent", rebuilt, again),
    ]


def check_reverse_order(spark: SparkSession, metadata: MetadataStore, name: str) -> dict[str, Any]:
    """Apply each batch on its own, newest first, to a scratch table; compare the business state."""
    spec = SPECS[name]
    contract = contracts.load(spec.contract)
    batches = metadata.committed_batches(contract.source_system, contract.source_entity)
    columns = tables.table_columns(contract, spec.extra_columns)
    business = [column for column in columns if column not in DELIVERY_COLUMNS]
    rules = dq_rules.for_entity(spec.entity)
    scratch = dataclasses.replace(spec, table_name=f"_check_{spec.table_name}")

    expected = table_checksum(spark, spec.table, business)
    spark.sql(f"DROP TABLE IF EXISTS {scratch.table} PURGE")
    try:
        spark.sql(
            tables.create_table_sql(
                scratch.table,
                contract,
                location=scratch.location,
                partition=scratch.partition,
                extra_columns=scratch.extra_columns,
            )
        )
        applied = 0
        for batch in reversed(batches):
            files = loader.bronze_uris([batch])
            if not files:  # a batch that extracted no rows has nothing to apply
                continue
            raw = spark.read.parquet(*files)
            valid = engine.with_orphan_flag(
                engine.with_checks(loader.prepare(spec, raw), rules).filter(F.col(ERROR_OK)),
                rules,
                spark,
            )
            valid.select(*columns).createOrReplaceTempView("scratch_source")
            spark.sql(tables.merge_sql(scratch.table, "scratch_source", key=contract.primary_key, columns=columns))
            applied += 1
        actual = table_checksum(spark, scratch.table, business)
        # Same business rows, so any remaining difference is in the delivery columns only.
        delivery = (
            spark.table(spec.table).select(*columns).exceptAll(spark.table(scratch.table).select(*columns)).count()
        )
    finally:
        spark.sql(f"DROP TABLE IF EXISTS {scratch.table} PURGE")

    result = compare(f"{name}/reverse-apply-order", expected, actual)
    result["batches_applied"] = applied
    result["rows_differing_in_delivery_columns"] = delivery
    return result


def check_shuffled_input(spark: SparkSession, metadata: MetadataStore, name: str) -> dict[str, Any]:
    """The same Bronze rows in another physical order must standardize to the same result."""
    spec = SPECS[name]
    contract = contracts.load(spec.contract)
    files = loader.bronze_uris(metadata.committed_batches(contract.source_system, contract.source_entity))
    raw = spark.read.parquet(*files)
    natural = checksum(loader.prepare(spec, raw))
    shuffled = checksum(loader.prepare(spec, raw.repartition(13, F.rand(SEED)).orderBy(F.rand(SEED + 1))))
    return compare(f"{name}/shuffle-input", natural, shuffled)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="tests.integration.processing.silver_checks",
        description="Idempotency and order-independence of the Silver build (spec §18 M2).",
    )
    parser.add_argument("--tables", default="policies,claims", help="comma-separated Silver tables")
    args = parser.parse_args(argv)

    spark = SparkSession.builder.appName("edl-silver-checks").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    checks: list[dict[str, Any]] = []
    with MetadataStore() as metadata:
        for name in [item.strip() for item in args.tables.split(",") if item.strip()]:
            if name not in SPECS:
                raise SystemExit(f"error: unknown table {name!r}; known: {', '.join(sorted(SPECS))}")
            checks += check_rebuild(spark, metadata, name)
            checks.append(check_reverse_order(spark, metadata, name))
            checks.append(check_shuffled_input(spark, metadata, name))

    for check in checks:
        print(json.dumps(check))
    spark.stop()
    return 0 if all(check["status"] == "PASSED" for check in checks) else 1


if __name__ == "__main__":
    sys.exit(main())
