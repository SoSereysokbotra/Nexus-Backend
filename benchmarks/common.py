"""What the benchmark scripts share: scales, paths, the as-of date and the S3 connection.

Every script runs from the repository root, on the host (``make_data.py``, ``run.py``) or in
the ``edl/spark:dev`` image (``spark_job.py``, ``pandas_job.py``), and reads the same .env
names the platform uses, so no endpoint, bucket or key is written here.
"""

from __future__ import annotations

import os
from datetime import date

# Payments per scale (spec Q7): 1M and 10M on the laptop, 50M on a cloud VM in M7.
SCALES = {"1m": 1_000_000, "10m": 10_000_000, "50m": 50_000_000}
SEED = 20261211
AS_OF = date(2026, 12, 11)  # the generator's as-of date, and the delinquency report's
PREFIX = "benchmarks"
PAYMENTS_PER_FILE = 1_000_000

RECEIVED = ("COMPLETED", "REFUNDED")
UNPAID = ("PENDING", "FAILED")
OUTPUTS = ("revenue", "delinquency", "customer_payments")


def bucket() -> str:
    return os.environ["BUCKET_PLATFORM"]


def data_path(scale: str, table: str) -> str:
    """Bucket-relative path of an input table, ``<bucket>/benchmarks/data/<scale>/<table>``."""
    return f"{bucket()}/{PREFIX}/data/{scale}/{table}"


def out_path(engine: str, scale: str, name: str) -> str:
    return f"{bucket()}/{PREFIX}/out/{engine}/{scale}/{name}"


def s3_filesystem(endpoint: str):
    """pyarrow's S3 client with the Spark batch identity: it reads and writes the platform bucket."""
    from pyarrow import fs

    scheme, _, host = endpoint.partition("://")
    return fs.S3FileSystem(
        access_key=os.environ["S3_ACCESS_KEY_SPARK_BATCH"],
        secret_key=os.environ["S3_SECRET_KEY_SPARK_BATCH"],
        endpoint_override=host,
        scheme=scheme,
        region=os.environ.get("S3_REGION", "us-east-1"),
    )


def cgroup_peak_bytes() -> int | None:
    """The container's peak memory (cgroup v2 ``memory.peak``), or None outside a container."""
    try:
        with open("/sys/fs/cgroup/memory.peak", encoding="ascii") as f:
            return int(f.read())
    except OSError:
        return None
