"""Helpers for the M6 F9 chaos test: a bounded object-store disk, filled and freed on purpose.

Spec §10.2 F9, §12.2 StorageHigh. Only for the edl-chaos project with
``infrastructure/compose/chaos-storage.yml``: SeaweedFS keeps its data on a 256 MiB tmpfs, so
filling it never touches the Docker disk. Filler objects go to their own bucket, written with
the storage admin identity, and are deleted again during recovery.
"""

from __future__ import annotations

import os
from datetime import UTC, date, datetime
from typing import Any

import httpx
from chaos_support import ChaosConfigError, compose

FILL_BUCKET = "chaos-fill"
# The second filler place: the Bronze bucket itself, under a prefix no batch lists. SeaweedFS
# gives every bucket volumes of its own, so the extractor is refused only when Bronze is full.
BRONZE_FILL_PREFIX = "_chaos_fill/"
FILL_OBJECT_BYTES = 1024 * 1024
FILL_LIMIT = 600  # 600 MiB: more than the 256 MiB disk, so a fill always ends


def customer_url(env: dict[str, str]) -> str:
    return f"http://127.0.0.1:{env.get('CUSTOMER_SERVICE_HOST_PORT', '8081')}"


def create_customers(env: dict[str, str], count: int, *, tag: str) -> list[int]:
    """Register ``count`` customers through the real API (crm_db); returns their ids."""
    headers = {"Authorization": f"ApiKey {env['SIMULATOR_API_KEY']}"}
    stamp = datetime.now(UTC).strftime("%Y%m%d%H%M%S%f")
    ids: list[int] = []
    with httpx.Client(base_url=customer_url(env), headers=headers, timeout=30) as client:
        for n in range(count):
            body = {
                "firstName": "Chaos",
                "lastName": f"F9 {tag} {n}",
                "email": f"chaos.f9.{tag}.{n}.{stamp}@example.com",
                "dateOfBirth": "1990-01-01",
                "city": "Phnom Penh",
                "countryCode": "KH",
                "registrationDate": date.today().isoformat(),
            }
            response = client.post("/v1/customers", json=body)
            if response.status_code != 201:
                raise ChaosConfigError(f"customer create failed: {response.status_code} {response.text[:300]}")
            ids.append(int(response.json()["customerId"]))
    return ids


def disk(env: dict[str, str], profiles: tuple[str, ...]) -> dict[str, Any]:
    """The SeaweedFS data disk as ``df`` sees it inside the container (exact, no scrape delay)."""
    result = compose(*profiles, "exec", "-T", "seaweedfs", "df", "-k", "/data", env=env, timeout=60)
    fields = result.stdout.strip().splitlines()[-1].split()
    size_kb, used_kb = int(fields[1]), int(fields[2])
    if size_kb > 300 * 1024:
        raise ChaosConfigError(f"the SeaweedFS disk is {size_kb} KiB: not the bounded chaos tmpfs, refusing to fill it")
    return {"size_bytes": size_kb * 1024, "used_bytes": used_kb * 1024, "ratio": round(used_kb / size_kb, 4)}


def admin_s3(env: dict[str, str]):
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=env["S3_ENDPOINT_HOST"],
        region_name=env.get("S3_REGION", "us-east-1"),
        aws_access_key_id=env["S3_ADMIN_ACCESS_KEY"],
        aws_secret_access_key=env["S3_ADMIN_SECRET_KEY"],
        config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 1}, connect_timeout=5, read_timeout=60),
    )


def create_fill_bucket(env: dict[str, str]) -> None:
    admin_s3(env).create_bucket(Bucket=FILL_BUCKET)


def _keys(client, bucket: str, prefix: str = "") -> list[str]:
    keys: list[str] = []
    for page in client.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        keys += [item["Key"] for item in page.get("Contents", [])]
    return keys


def fill_until(env: dict[str, str], profiles: tuple[str, ...], ratio: float) -> dict[str, Any]:
    """Write filler objects until the disk is at least ``ratio`` used; every write must succeed."""
    client = admin_s3(env)
    start = len(_keys(client, FILL_BUCKET))
    blob = os.urandom(FILL_OBJECT_BYTES)
    written = 0
    state = disk(env, profiles)
    while state["ratio"] < ratio:
        if written >= FILL_LIMIT:
            raise ChaosConfigError(f"the disk did not reach {ratio:.0%} after {written} objects: {state}")
        client.put_object(Bucket=FILL_BUCKET, Key=f"fill-{start + written:04d}", Body=blob)
        written += 1
        state = disk(env, profiles)
    return {"objects": written, **state}


def _write_until_refused(env, profiles, client, bucket: str, prefix: str, start: int) -> dict[str, Any]:
    from botocore.exceptions import BotoCoreError, ClientError

    blob = os.urandom(FILL_OBJECT_BYTES)
    last_ok = disk(env, profiles)
    for n in range(FILL_LIMIT):
        try:
            client.put_object(Bucket=bucket, Key=f"{prefix}fill-{start + n:04d}", Body=blob)
        except (ClientError, BotoCoreError) as err:
            return {
                "bucket": bucket,
                "objects_written": n,
                "last_accepted": last_ok,
                "at_refusal": disk(env, profiles),
                "refused_at": datetime.now(UTC).isoformat(timespec="seconds"),
                "error": f"{type(err).__name__}: {str(err)[:200]}",
            }
        last_ok = disk(env, profiles)
    raise ChaosConfigError(f"{bucket}: no write was refused after {FILL_LIMIT} objects: {last_ok}")


def fill_until_refused(env: dict[str, str], profiles: tuple[str, ...]) -> dict[str, Any]:
    """Write until the filler bucket is refused, then until Bronze is refused too."""
    client = admin_s3(env)
    filler = _write_until_refused(env, profiles, client, FILL_BUCKET, "", len(_keys(client, FILL_BUCKET)))
    bronze_bucket = env.get("BUCKET_BRONZE", "bronze")
    bronze = _write_until_refused(env, profiles, client, bronze_bucket, BRONZE_FILL_PREFIX, 0)
    return {"filler_bucket": filler, "bronze_bucket": bronze}


def delete_fill(env: dict[str, str]) -> int:
    """Delete every filler object (retention, in production terms); returns how many."""
    client = admin_s3(env)
    deleted = 0
    for bucket, prefix in ((FILL_BUCKET, ""), (env.get("BUCKET_BRONZE", "bronze"), BRONZE_FILL_PREFIX)):
        keys = _keys(client, bucket, prefix)
        for start in range(0, len(keys), 500):
            batch = [{"Key": key} for key in keys[start : start + 500]]
            result = client.delete_objects(Bucket=bucket, Delete={"Objects": batch, "Quiet": True})
            if result.get("Errors"):
                raise ChaosConfigError(f"delete failed in {bucket}: {result['Errors'][:3]}")
            deleted += len(batch)
    return deleted


def wait_writable(env: dict[str, str], *, timeout: float = 300) -> float:
    """Seconds until Bronze takes a write again: SeaweedFS lifts its read-only mark on its next check."""
    import time

    from botocore.exceptions import BotoCoreError, ClientError

    client = admin_s3(env)
    bucket = env.get("BUCKET_BRONZE", "bronze")
    began = time.monotonic()
    while True:
        try:
            client.put_object(Bucket=bucket, Key=f"{BRONZE_FILL_PREFIX}writable-probe", Body=b"ok")
            client.delete_object(Bucket=bucket, Key=f"{BRONZE_FILL_PREFIX}writable-probe")
            return round(time.monotonic() - began, 1)
        except (ClientError, BotoCoreError) as err:
            if time.monotonic() - began > timeout:
                raise ChaosConfigError(f"Bronze still refuses writes after {timeout:.0f}s: {err}") from err
            time.sleep(5)


def vacuum(env: dict[str, str], profiles: tuple[str, ...]) -> str:
    """Reclaim deleted space now (SeaweedFS also vacuums by itself, every 14 minutes)."""
    script = "lock\nvolume.vacuum -garbageThreshold 0.1\nunlock\n"
    result = compose(*profiles, "exec", "-T", "seaweedfs", "weed", "shell", env=env, timeout=300, input_text=script)
    return result.stdout[-500:]
