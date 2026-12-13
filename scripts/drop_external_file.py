# /// script
# requires-python = ">=3.12,<3.13"
# dependencies = ["boto3>=1.35", "python-dotenv>=1.2.4"]
# ///
"""Drop an external file into the landing zone, as a vendor would (spec §5.5).

In development nobody uploads files by hand: this script plays the third party. It writes a
CSV of country codes and their region, or a deliberately broken file with ``--defect``, so
the rejection path can be demonstrated too.

Usage (from the repository root, with the `lake` profile running):

    uv run scripts/drop_external_file.py                        # a valid delivery
    uv run scripts/drop_external_file.py --defect header        # a column is missing
    uv run scripts/drop_external_file.py --defect missing       # a required value is empty
    uv run scripts/drop_external_file.py --defect duplicate     # a repeated primary key
    uv run scripts/drop_external_file.py --defect empty         # a header and no rows
    uv run scripts/drop_external_file.py --defect format        # not a CSV

It writes to the landing bucket with the ``file_drop`` identity, which the access matrix
allows to write that bucket and nothing else (§6.1). It cannot read the file back, and it
does not need to.

The data is a hand-written subset of the UN M49 region scheme (docs/data-sources.md). It is
reference data, not personal data, and it is regenerated here rather than downloaded.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import os
import sys
from datetime import UTC, datetime
from pathlib import Path

import boto3
from botocore.config import Config
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[1]
DATASET_KEY = "external/country_region"
DEFECTS = ("header", "missing", "duplicate", "empty", "format")

# ISO 3166-1 alpha-2 -> name, UN M49 region, UN M49 sub-region.
COUNTRIES = [
    ("AE", "United Arab Emirates", "Asia", "Western Asia"),
    ("AR", "Argentina", "Americas", "South America"),
    ("AT", "Austria", "Europe", "Western Europe"),
    ("AU", "Australia", "Oceania", "Australia and New Zealand"),
    ("BE", "Belgium", "Europe", "Western Europe"),
    ("BR", "Brazil", "Americas", "South America"),
    ("CA", "Canada", "Americas", "Northern America"),
    ("CH", "Switzerland", "Europe", "Western Europe"),
    ("CL", "Chile", "Americas", "South America"),
    ("CN", "China", "Asia", "Eastern Asia"),
    ("CO", "Colombia", "Americas", "South America"),
    ("CZ", "Czechia", "Europe", "Eastern Europe"),
    ("DE", "Germany", "Europe", "Western Europe"),
    ("DK", "Denmark", "Europe", "Northern Europe"),
    ("EG", "Egypt", "Africa", "Northern Africa"),
    ("ES", "Spain", "Europe", "Southern Europe"),
    ("FI", "Finland", "Europe", "Northern Europe"),
    ("FR", "France", "Europe", "Western Europe"),
    ("GB", "United Kingdom", "Europe", "Northern Europe"),
    ("GR", "Greece", "Europe", "Southern Europe"),
    ("ID", "Indonesia", "Asia", "South-eastern Asia"),
    ("IE", "Ireland", "Europe", "Northern Europe"),
    ("IL", "Israel", "Asia", "Western Asia"),
    ("IN", "India", "Asia", "Southern Asia"),
    ("IT", "Italy", "Europe", "Southern Europe"),
    ("JP", "Japan", "Asia", "Eastern Asia"),
    ("KE", "Kenya", "Africa", "Sub-Saharan Africa"),
    ("KR", "Republic of Korea", "Asia", "Eastern Asia"),
    ("MA", "Morocco", "Africa", "Northern Africa"),
    ("MX", "Mexico", "Americas", "Latin America and the Caribbean"),
    ("MY", "Malaysia", "Asia", "South-eastern Asia"),
    ("NG", "Nigeria", "Africa", "Sub-Saharan Africa"),
    ("NL", "Netherlands", "Europe", "Western Europe"),
    ("NO", "Norway", "Europe", "Northern Europe"),
    ("NZ", "New Zealand", "Oceania", "Australia and New Zealand"),
    ("PH", "Philippines", "Asia", "South-eastern Asia"),
    ("PL", "Poland", "Europe", "Eastern Europe"),
    ("PT", "Portugal", "Europe", "Southern Europe"),
    ("SA", "Saudi Arabia", "Asia", "Western Asia"),
    ("SE", "Sweden", "Europe", "Northern Europe"),
    ("SG", "Singapore", "Asia", "South-eastern Asia"),
    ("TH", "Thailand", "Asia", "South-eastern Asia"),
    ("TR", "Türkiye", "Asia", "Western Asia"),
    ("US", "United States", "Americas", "Northern America"),
    ("ZA", "South Africa", "Africa", "Sub-Saharan Africa"),
]

HEADER = ["country_code", "country_name", "region", "sub_region"]


def render(defect: str | None = None) -> bytes:
    """The file's bytes: a valid delivery, or one with the chosen defect."""
    rows = [list(row) for row in COUNTRIES]
    header = HEADER
    if defect == "header":
        header = ["country_code", "country_name", "region"]  # missing sub_region
        rows = [[code, name, region] for code, name, region, _ in COUNTRIES]
    elif defect == "missing":
        rows[3][0] = ""  # country_code is required, so this row cannot be loaded
    elif defect == "duplicate":
        rows.append(list(rows[0]))
    elif defect == "empty":
        rows = []
    elif defect == "format":
        return b'{"country_code": "US", "region": "Americas"}\n'

    buffer = io.StringIO()
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(header)
    writer.writerows(rows)
    return buffer.getvalue().encode("utf-8")


def require(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        sys.exit(f"error: environment variable {name} is not set (see .env.example)")
    return value


def client_for_file_drop():
    load_dotenv(REPO_ROOT / ".env", override=False)
    endpoint = os.environ.get("S3_ENDPOINT_HOST", "").strip() or require("S3_ENDPOINT")
    path_style = os.environ.get("S3_PATH_STYLE_ACCESS", "true").strip().lower() == "true"
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name=os.environ.get("S3_REGION", "us-east-1"),
        aws_access_key_id=require("S3_ACCESS_KEY_FILE_DROP"),
        aws_secret_access_key=require("S3_SECRET_KEY_FILE_DROP"),
        config=Config(s3={"addressing_style": "path" if path_style else "auto"}, connect_timeout=5, read_timeout=60),
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Drop a file into the landing zone as a vendor would (§5.5).")
    parser.add_argument("--defect", choices=DEFECTS, help="deliver a broken file instead of a valid one")
    parser.add_argument("--name", help="object name (default: country_region_<UTC timestamp>.csv)")
    args = parser.parse_args(argv)

    extension = ".json" if args.defect == "format" else ".csv"
    name = args.name or f"country_region_{datetime.now(UTC):%Y%m%dT%H%M%SZ}{extension}"
    bucket = require_bucket()
    data = render(args.defect)
    client_for_file_drop().put_object(Bucket=bucket, Key=f"{DATASET_KEY}/{name}", Body=data)

    print(f"dropped: s3://{bucket}/{DATASET_KEY}/{name} ({len(data)} bytes, sha256 {_sha256(data)[:16]}…)")
    if args.defect:
        print(f"this file is broken on purpose ({args.defect}); the job must reject it.")
    print("next: uv run python -m ingestion.external external.country_region")
    return 0


def require_bucket() -> str:
    load_dotenv(REPO_ROOT / ".env", override=False)
    return require("BUCKET_LANDING")


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


if __name__ == "__main__":
    sys.exit(main())
