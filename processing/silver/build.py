"""Bronze -> Silver for the tables in this milestone (spec §7, §8).

    docker compose --profile spark,catalog,lake run --rm spark \
        /opt/edl/processing/silver/build.py --tables country_region,customers

    ... --tables all --full        # rebuild from every Bronze batch (§7.3)

The paths of the arguments are container paths: the repository is mounted at /opt/edl. Prints
one JSON summary line per table, and exits non-zero if any table failed.
"""

from __future__ import annotations

import argparse
import json
import sys

from pyspark.sql import SparkSession

from ingestion.metadata.store import MetadataStore
from processing.silver import loader
from processing.silver.specs import BUILD_ORDER, SPECS


def build_order() -> list[str]:
    """Every table, upstream first (§9.2); a table with no place in the order is a bug, not a skip."""
    unknown = sorted(set(SPECS) - set(BUILD_ORDER))
    if unknown:
        raise SystemExit(f"error: table(s) {unknown} have no place in BUILD_ORDER ({', '.join(BUILD_ORDER)})")
    return list(BUILD_ORDER)


def parse_tables(names: list[str]) -> list[str]:
    """`all`, or the named Silver tables; an unknown name is a message, not a traceback."""
    if names == ["all"]:
        return build_order()
    unknown = [name for name in names if name not in SPECS]
    if unknown:
        raise SystemExit(f"error: unknown table(s) {unknown}; known: {', '.join(sorted(SPECS))}")
    return names


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="processing.silver.build",
        description="Build Silver tables from Bronze batches (spec §7).",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("--tables", required=True, help=f"comma-separated, or 'all' ({', '.join(BUILD_ORDER)})")
    parser.add_argument("--full", action="store_true", help="read every Bronze batch, not only pending ones")
    args = parser.parse_args(argv)

    tables_to_build = parse_tables([name.strip() for name in args.tables.split(",") if name.strip()])
    spark = SparkSession.builder.appName("edl-build-silver").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    failed = False
    with MetadataStore() as metadata:
        for name in tables_to_build:
            try:
                summary = loader.build(SPECS[name], spark=spark, metadata=metadata, full=args.full)
            except Exception as err:  # noqa: BLE001 - one bad table must not stop the others
                failed = True
                print(json.dumps({"entity": name, "status": "FAILED", "error": f"{type(err).__name__}: {err}"}))
                continue
            print(summary.json(), flush=True)
    spark.stop()
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
