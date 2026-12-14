"""Print the physical plans of the Gold jobs, for ``docs/performance/plans/`` (spec §7.5).

    docker compose --profile spark run --rm spark \
        /opt/edl/processing/gold/explain.py --as-of 2026-12-14 > plans.txt

For each dataset, the formatted plan before execution and the final adaptive plan after the
rows are computed (AQE rewrites joins and shuffles at run time, so only the second shows what
ran). Nothing is published. The repository is mounted read-only in the container, so the
plans go to stdout between ``### PLAN <dataset>`` and ``### END`` lines;
``docs/performance/README.md`` says how they are split into files.
"""

from __future__ import annotations

import argparse
import contextlib
import io
import sys
from datetime import date

from pyspark.sql import SparkSession

from processing.gold.build import DATASETS


def plan(rows, mode: str = "formatted") -> str:
    buffer = io.StringIO()
    with contextlib.redirect_stdout(buffer):
        rows.explain(mode=mode)
    return buffer.getvalue().rstrip()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="processing.gold.explain", description=__doc__.splitlines()[0])
    parser.add_argument("--as-of", type=date.fromisoformat, required=True)
    parser.add_argument("--dataset", choices=list(DATASETS), action="append", help="default: all")
    args = parser.parse_args(argv)

    spark = SparkSession.builder.appName("edl-gold-explain").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    for name in args.dataset or DATASETS:
        rows, _ = DATASETS[name].frame(spark, args.as_of)
        before = plan(rows)
        count = len(rows.collect())  # same query execution: its adaptive plan becomes final
        print(f"### PLAN {name}")
        print(f"-- as of {args.as_of}, {count} rows")
        print("-- Before execution\n")
        print(before)
        print("\n-- Final adaptive plan (after execution)\n")
        print(plan(rows))
        print("### END", flush=True)
    spark.stop()
    return 0


if __name__ == "__main__":
    sys.exit(main())
