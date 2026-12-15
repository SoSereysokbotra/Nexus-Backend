"""Conformance item 8: every cell of the access matrix is enforced (spec §6.1, §15.4.1; ADR-024).

For each component x bucket x operation: allowed operations succeed, denied ones return 403.
  read  -> get, list        write -> put, delete
"""

from __future__ import annotations

import pytest
from botocore.exceptions import ClientError
from s3_helpers import MATRIX, component_client, make_client

pytestmark = pytest.mark.integration

OPERATIONS = {"get": "read", "list": "read", "put": "write", "delete": "write"}

CASES = [
    pytest.param(
        comp["id"],
        comp["env_id"],
        bucket_var,
        op,
        OPERATIONS[op] in comp["access"].get(bucket_var, []),
        id=f"{comp['id']}-{bucket_var.removeprefix('BUCKET_').lower()}-{op}",
    )
    for comp in MATRIX["components"]
    for bucket_var in MATRIX["buckets"]
    for op in OPERATIONS
]


def _attempt(client, admin, bucket: str, op: str, seed_key: str, prefix: str, comp_id: str) -> None:
    if op == "get":
        client.get_object(Bucket=bucket, Key=seed_key)["Body"].read()
    elif op == "list":
        client.list_objects_v2(Bucket=bucket, Prefix=prefix)
    elif op == "put":
        client.put_object(Bucket=bucket, Key=f"{prefix}{comp_id}-put.txt", Body=b"x")
    elif op == "delete":
        key = f"{prefix}{comp_id}-delete.txt"
        admin.put_object(Bucket=bucket, Key=key, Body=b"x")  # target must exist
        client.delete_object(Bucket=bucket, Key=key)


@pytest.mark.parametrize(("comp_id", "env_id", "bucket_var", "op", "allowed"), CASES)
def test_access_matrix_cell(comp_id, env_id, bucket_var, op, allowed, admin, bucket_names, seeded, run_prefix):
    client = component_client(env_id)
    bucket = bucket_names[bucket_var]
    if allowed:
        _attempt(client, admin, bucket, op, seeded, run_prefix, comp_id)
    else:
        with pytest.raises(ClientError) as exc:
            _attempt(client, admin, bucket, op, seeded, run_prefix, comp_id)
        assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 403, (
            f"{comp_id} {op} on {bucket}: expected 403, got {exc.value.response['Error']}"
        )


def test_component_cannot_create_buckets(bucket_names):
    """Only the bootstrap admin creates buckets (auto-create is off)."""
    comp = MATRIX["components"][0]
    with pytest.raises(ClientError) as exc:
        component_client(comp["env_id"]).create_bucket(Bucket="conformance-should-not-exist")
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 403


@pytest.mark.parametrize("op", ["list_buckets", "get", "put"])
def test_anonymous_access_is_denied(op, bucket_names, seeded, run_prefix):
    anon = make_client(None, None)
    bronze = bucket_names["BUCKET_BRONZE"]
    with pytest.raises(ClientError) as exc:
        if op == "list_buckets":
            anon.list_buckets()
        elif op == "get":
            anon.get_object(Bucket=bronze, Key=seeded)
        else:
            anon.put_object(Bucket=bronze, Key=f"{run_prefix}anon.txt", Body=b"x")
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 403
