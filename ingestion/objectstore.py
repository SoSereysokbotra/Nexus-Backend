"""The object store, as the ingestion jobs see it (spec §6.1, §15.4.1).

Only the portable S3 API is used (put, copy, list, delete), so switching the backend
(STORAGE_BACKEND, ADR-002) changes no code here. The jobs authenticate as the ``ingestion``
component, which the access matrix allows to read and write ``landing`` and ``bronze`` only.

``ObjectStore`` is the small surface the Bronze writer needs; tests use an in-memory one.
"""

from __future__ import annotations

import os
from collections.abc import Iterable
from pathlib import Path
from typing import Protocol

import boto3
from botocore.config import Config
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[1]
DELETE_BATCH = 1000  # the S3 DeleteObjects limit


class ConfigError(RuntimeError):
    """A required setting is missing; the message says which one."""


class ObjectStore(Protocol):
    bucket: str

    def put(self, key: str, data: bytes) -> None: ...

    def get(self, key: str) -> bytes: ...

    def copy(self, source_key: str, target_key: str) -> None: ...

    def list(self, prefix: str) -> list[str]: ...

    def delete(self, keys: Iterable[str]) -> None: ...


def _require(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ConfigError(f"{name} is not set (copy .env.example to .env and fill it in)")
    return value


class S3ObjectStore:
    """One bucket, through boto3 and nothing backend-specific."""

    def __init__(self, bucket: str, client) -> None:
        self.bucket = bucket
        self._client = client

    @classmethod
    def from_env(cls, bucket_var: str, *, component: str = "ingestion") -> S3ObjectStore:
        """One of the layer buckets (``landing``, ``bronze``, ...) as ``component`` (§6.1)."""
        load_dotenv(REPO_ROOT / ".env", override=False)
        endpoint = os.environ.get("S3_ENDPOINT_HOST", "").strip() or _require("S3_ENDPOINT")
        path_style = os.environ.get("S3_PATH_STYLE_ACCESS", "true").strip().lower() == "true"
        client = boto3.client(
            "s3",
            endpoint_url=endpoint,
            region_name=os.environ.get("S3_REGION", "us-east-1"),
            aws_access_key_id=_require(f"S3_ACCESS_KEY_{component.upper()}"),
            aws_secret_access_key=_require(f"S3_SECRET_KEY_{component.upper()}"),
            # botocore's own retries cover throttling and transient 5xx of single requests;
            # the extractor retries a whole attempt on connection loss (§5.1).
            config=Config(
                s3={"addressing_style": "path" if path_style else "auto"},
                retries={"max_attempts": 3, "mode": "standard"},
                connect_timeout=5,
                read_timeout=60,
            ),
        )
        return cls(_require(f"BUCKET_{bucket_var.upper()}"), client)

    @classmethod
    def bronze_from_env(cls) -> S3ObjectStore:
        return cls.from_env("bronze")

    def put(self, key: str, data: bytes) -> None:
        self._client.put_object(Bucket=self.bucket, Key=key, Body=data)

    def get(self, key: str) -> bytes:
        return self._client.get_object(Bucket=self.bucket, Key=key)["Body"].read()

    def copy(self, source_key: str, target_key: str) -> None:
        self._client.copy_object(
            Bucket=self.bucket, Key=target_key, CopySource={"Bucket": self.bucket, "Key": source_key}
        )

    def list(self, prefix: str) -> list[str]:
        keys: list[str] = []
        for page in self._client.get_paginator("list_objects_v2").paginate(Bucket=self.bucket, Prefix=prefix):
            keys.extend(item["Key"] for item in page.get("Contents", []))
        return sorted(keys)

    def delete(self, keys: Iterable[str]) -> None:
        keys = list(keys)
        for start in range(0, len(keys), DELETE_BATCH):
            chunk = keys[start : start + DELETE_BATCH]
            response = self._client.delete_objects(
                Bucket=self.bucket, Delete={"Objects": [{"Key": key} for key in chunk], "Quiet": True}
            )
            if response.get("Errors"):
                first = response["Errors"][0]
                raise RuntimeError(
                    f"could not delete {len(response['Errors'])} object(s) from {self.bucket}, "
                    f"e.g. {first.get('Key')}: {first.get('Code')} {first.get('Message')}"
                )
