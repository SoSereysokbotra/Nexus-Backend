"""Fixtures for the object-store conformance suite (spec §15.4.1; ADR-002, ADR-024).

Endpoint-agnostic: talks to whatever S3 endpoint .env points at, using only the S3 API.
Requires the `lake` profile to be running:
    uv run scripts/init_storage_identities.py
    docker compose --profile lake up -d --wait
    uv run scripts/init_object_store.py
    uv run pytest -m integration tests/integration/object_store
"""

from __future__ import annotations

import os
import uuid

import pytest
from botocore.exceptions import EndpointConnectionError
from s3_helpers import MATRIX, delete_prefix, endpoint_url, make_client

CONFORMANCE_PREFIX = "_conformance"


@pytest.fixture(scope="session")
def admin():
    client = make_client(os.environ["S3_ADMIN_ACCESS_KEY"], os.environ["S3_ADMIN_SECRET_KEY"])
    try:
        client.list_buckets()
    except EndpointConnectionError:
        pytest.fail(
            f"object store not reachable at {endpoint_url()}; start it with: docker compose --profile lake up -d --wait"
        )
    return client


@pytest.fixture(scope="session")
def bucket_names() -> dict[str, str]:
    return {var: os.environ[var] for var in MATRIX["buckets"]}


@pytest.fixture(scope="session")
def run_prefix() -> str:
    """Unique key prefix per test run, so runs never collide and clean-up is targeted."""
    return f"{CONFORMANCE_PREFIX}/{uuid.uuid4().hex[:10]}/"


@pytest.fixture(scope="session")
def seeded(admin, bucket_names, run_prefix):
    """Put one seed object in every layer bucket; remove everything under run_prefix afterwards."""
    present = {b["Name"] for b in admin.list_buckets()["Buckets"]}
    missing = [b for b in bucket_names.values() if b not in present]
    if missing:
        pytest.fail(f"buckets missing: {missing}; run: uv run scripts/init_object_store.py")
    seed_key = f"{run_prefix}seed.txt"
    for bucket in bucket_names.values():
        admin.put_object(Bucket=bucket, Key=seed_key, Body=b"seed")
    yield seed_key
    for bucket in bucket_names.values():
        delete_prefix(admin, bucket, run_prefix)
