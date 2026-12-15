"""Conformance items 1-3: the S3 behaviour the platform relies on (spec §15.4.1).

1. Create a bucket. Put, get and overwrite objects. Ranged GET.
2. Multipart upload (>= 2 parts x 8 MiB).
3. List with a prefix and pagination (> 1,000 keys). Copy and delete (staging -> commit, §5.1).
"""

from __future__ import annotations

import os
import uuid
from concurrent.futures import ThreadPoolExecutor

import pytest
from botocore.exceptions import ClientError
from s3_helpers import component_client, delete_prefix

pytestmark = pytest.mark.integration

PART_SIZE = 8 * 1024 * 1024  # 8 MiB


@pytest.fixture
def temp_bucket(admin):
    name = f"conformance-{uuid.uuid4().hex[:10]}"
    admin.create_bucket(Bucket=name)
    yield name
    delete_prefix(admin, name, "")
    admin.delete_bucket(Bucket=name)


# ---- Item 1 ----


def test_create_bucket_is_listed(admin, temp_bucket):
    assert temp_bucket in {b["Name"] for b in admin.list_buckets()["Buckets"]}


def test_put_get_overwrite(admin, temp_bucket):
    admin.put_object(Bucket=temp_bucket, Key="a.txt", Body=b"first")
    assert admin.get_object(Bucket=temp_bucket, Key="a.txt")["Body"].read() == b"first"
    admin.put_object(Bucket=temp_bucket, Key="a.txt", Body=b"second version")
    assert admin.get_object(Bucket=temp_bucket, Key="a.txt")["Body"].read() == b"second version"


def test_ranged_get(admin, temp_bucket):
    admin.put_object(Bucket=temp_bucket, Key="r.bin", Body=b"0123456789")
    resp = admin.get_object(Bucket=temp_bucket, Key="r.bin", Range="bytes=2-5")
    assert resp["Body"].read() == b"2345"
    assert resp["ResponseMetadata"]["HTTPStatusCode"] == 206


def test_get_missing_key_is_404(admin, temp_bucket):
    with pytest.raises(ClientError) as exc:
        admin.get_object(Bucket=temp_bucket, Key="nope.txt")
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404


# ---- Item 2 (as the ingestion component, in Bronze: how extractors write large files) ----


def test_multipart_upload(bucket_names, seeded, run_prefix):
    client = component_client("INGESTION")
    bucket, key = bucket_names["BUCKET_BRONZE"], f"{run_prefix}multipart.bin"
    parts_data = [os.urandom(PART_SIZE), os.urandom(PART_SIZE), b"tail-part"]
    upload = client.create_multipart_upload(Bucket=bucket, Key=key)
    try:
        parts = []
        for number, data in enumerate(parts_data, start=1):
            etag = client.upload_part(
                Bucket=bucket, Key=key, UploadId=upload["UploadId"], PartNumber=number, Body=data
            )["ETag"]
            parts.append({"PartNumber": number, "ETag": etag})
        client.complete_multipart_upload(
            Bucket=bucket, Key=key, UploadId=upload["UploadId"], MultipartUpload={"Parts": parts}
        )
    except Exception:
        client.abort_multipart_upload(Bucket=bucket, Key=key, UploadId=upload["UploadId"])
        raise
    expected = b"".join(parts_data)
    assert client.head_object(Bucket=bucket, Key=key)["ContentLength"] == len(expected)
    assert client.get_object(Bucket=bucket, Key=key)["Body"].read() == expected
    # A range crossing the boundary between part 1 and part 2.
    boundary = client.get_object(Bucket=bucket, Key=key, Range=f"bytes={PART_SIZE - 4}-{PART_SIZE + 3}")["Body"].read()
    assert boundary == expected[PART_SIZE - 4 : PART_SIZE + 4]


# ---- Item 3 ----


def test_list_with_prefix_and_pagination(admin, temp_bucket):
    keys = [f"data/part-{i:05d}.txt" for i in range(1100)]
    noise = [f"other/x-{i}.txt" for i in range(5)]
    with ThreadPoolExecutor(max_workers=16) as pool:
        list(pool.map(lambda k: admin.put_object(Bucket=temp_bucket, Key=k, Body=b"."), keys + noise))

    pages, listed = 0, []
    for page in admin.get_paginator("list_objects_v2").paginate(
        Bucket=temp_bucket, Prefix="data/", PaginationConfig={"PageSize": 1000}
    ):
        pages += 1
        listed += [o["Key"] for o in page.get("Contents", [])]
    assert pages >= 2, "more than 1,000 keys must span several pages"
    assert listed == sorted(keys), "prefix filter must exclude other keys; order must be lexicographic"


def test_copy_then_delete_staging_commit(bucket_names, seeded, run_prefix):
    """The batch extractor's commit step (§5.1): write to staging, copy to final, delete staging."""
    client = component_client("INGESTION")
    bucket = bucket_names["BUCKET_BRONZE"]
    staging, final = f"{run_prefix}_staging/b1/part-0.parquet", f"{run_prefix}final/b1/part-0.parquet"
    client.put_object(Bucket=bucket, Key=staging, Body=b"parquet-bytes")
    client.copy_object(Bucket=bucket, Key=final, CopySource={"Bucket": bucket, "Key": staging})
    client.delete_object(Bucket=bucket, Key=staging)

    assert client.get_object(Bucket=bucket, Key=final)["Body"].read() == b"parquet-bytes"
    with pytest.raises(ClientError) as exc:
        client.head_object(Bucket=bucket, Key=staging)
    assert exc.value.response["ResponseMetadata"]["HTTPStatusCode"] == 404
