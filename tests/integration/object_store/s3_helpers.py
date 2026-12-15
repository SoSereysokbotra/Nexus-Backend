"""Shared S3 client and matrix helpers (uniquely named to avoid conftest module collisions)."""

from __future__ import annotations

import os
from pathlib import Path

import boto3
import pytest
import yaml
from botocore.config import Config
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[3]
load_dotenv(REPO_ROOT / ".env")

MATRIX = yaml.safe_load((REPO_ROOT / "infrastructure" / "storage" / "access-matrix.yaml").read_text(encoding="utf-8"))


def endpoint_url() -> str:
    return os.environ.get("S3_ENDPOINT_HOST") or os.environ["S3_ENDPOINT"]


def make_client(access_key: str | None, secret_key: str | None, **config):
    kwargs = {}
    if access_key is None:  # anonymous
        from botocore import UNSIGNED

        kwargs["config"] = Config(signature_version=UNSIGNED, s3={"addressing_style": "path"}, **config)
    else:
        kwargs.update(
            aws_access_key_id=access_key,
            aws_secret_access_key=secret_key,
            config=Config(s3={"addressing_style": "path"}, retries={"max_attempts": 2}, **config),
        )
    return boto3.client(
        "s3", endpoint_url=endpoint_url(), region_name=os.environ.get("S3_REGION", "us-east-1"), **kwargs
    )


def component_client(env_id: str):
    ak, sk = os.environ.get(f"S3_ACCESS_KEY_{env_id}"), os.environ.get(f"S3_SECRET_KEY_{env_id}")
    if not ak or not sk:
        pytest.fail(f"S3_ACCESS_KEY_{env_id} / S3_SECRET_KEY_{env_id} not set in .env")
    return make_client(ak, sk)


def delete_prefix(client, bucket: str, prefix: str) -> None:
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        keys = [{"Key": o["Key"]} for o in page.get("Contents", [])]
        for i in range(0, len(keys), 1000):
            client.delete_objects(Bucket=bucket, Delete={"Objects": keys[i : i + 1000], "Quiet": True})
