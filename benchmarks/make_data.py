"""Writes the benchmark's input: ``policies`` and exactly N ``payments`` as Parquet in the lake.

    uv run python -m benchmarks.make_data --scale 1m

The rows come from the synthetic generator (spec §4.6, the default profile without defects),
customer by customer, until the scale's payment count is reached; the last customer's
payments are cut at that count. They are written as Silver holds them (standardized codes,
``decimal(12,2)`` money, UTC timestamps) to ``s3://<platform>/benchmarks/data/<scale>/``,
in files of one million payments, so both engines read the same bytes from object storage.
"""

from __future__ import annotations

import argparse
import itertools
import json
import os
import sys
import time
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from dotenv import load_dotenv

from benchmarks import common
from generator.profile import load_profile
from generator.world import CountingIds, WorldBuilder

MONEY = pa.decimal128(12, 2)
TIMESTAMP = pa.timestamp("us", tz="UTC")
PAYMENTS = pa.schema(
    [
        ("payment_id", pa.int64()),
        ("policy_id", pa.int64()),
        ("customer_id", pa.int64()),
        ("amount", MONEY),
        ("due_date", pa.date32()),
        ("payment_date", TIMESTAMP),
        ("method", pa.string()),
        ("status", pa.string()),
    ]
)
POLICIES = pa.schema(
    [
        ("policy_id", pa.int64()),
        ("customer_id", pa.int64()),
        ("policy_type", pa.string()),
        ("premium_amount", MONEY),
        ("billing_frequency", pa.string()),
        ("start_date", pa.date32()),
        ("end_date", pa.date32()),
        ("status", pa.string()),
        ("updated_at", TIMESTAMP),
    ]
)


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scale", choices=common.SCALES, required=True)
    args = parser.parse_args()
    load_dotenv(Path(__file__).resolve().parents[1] / ".env")
    s3 = common.s3_filesystem(os.environ["S3_ENDPOINT_HOST"])
    target = common.SCALES[args.scale]
    root = f"{common.bucket()}/{common.PREFIX}/data/{args.scale}"
    s3.delete_dir_contents(root, missing_dir_ok=True)

    builder = WorldBuilder(
        load_profile("default").with_defects({}), seed=common.SEED, as_of=common.AS_OF, ids=CountingIds()
    )
    started = time.monotonic()
    written = customers = 0
    payments: list[dict] = []
    policies: list[dict] = []
    files = 0

    def flush() -> None:
        nonlocal payments, files
        table = pa.Table.from_pylist(payments, schema=PAYMENTS)
        pq.write_table(table, f"{root}/payments/part-{files:05d}.parquet", filesystem=s3)
        files += 1
        payments = []

    for index in itertools.count():
        bundle = builder.bundle(index)
        customers += 1
        policies.extend({name: getattr(p, name) for name in POLICIES.names} for p in bundle.policies)
        for p in bundle.payments:
            written += 1
            payments.append(
                {
                    "payment_id": written,
                    "policy_id": p.policy_id,
                    "customer_id": p.customer_id,
                    "amount": p.amount,
                    "due_date": p.due_date,
                    "payment_date": p.payment_date,
                    "method": p.method,
                    "status": p.status,
                }
            )
            if len(payments) == common.PAYMENTS_PER_FILE:
                flush()
            if written == target:
                break
        if customers % 10_000 == 0:
            rate = customers / (time.monotonic() - started)
            print(f"\r  {written:,}/{target:,} payments, {customers:,} customers ({rate:,.0f}/s)", end="", flush=True)
        if written == target:
            break
    if payments:
        flush()
    pq.write_table(
        pa.Table.from_pylist(policies, schema=POLICIES), f"{root}/policies/part-00000.parquet", filesystem=s3
    )
    meta = {
        "scale": args.scale,
        "payments": written,
        "policies": len(policies),
        "customers": customers,
        "payment_files": files,
        "seed": common.SEED,
        "as_of": common.AS_OF.isoformat(),
        "profile": "default (no defects)",
        "seconds": round(time.monotonic() - started, 1),
    }
    with s3.open_output_stream(f"{root}/_meta.json") as f:
        f.write(json.dumps(meta).encode())
    print("\n" + json.dumps(meta))
    return 0


if __name__ == "__main__":
    sys.exit(main())
