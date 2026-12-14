"""Locations a processing job reads and writes (spec §6.1, §15.4.1).

Bucket names come from the environment, never from code, so switching the backend or renaming
a bucket changes `.env` only. Everything a Spark job touches is an ``s3a://`` URI: one storage
configuration for Spark, Iceberg and plain Parquet (§15.4.2).
"""

from __future__ import annotations

import os


class ConfigError(RuntimeError):
    """A required setting is missing; the message says which one."""


def require(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ConfigError(f"{name} is not set (see infrastructure/compose/spark.yml)")
    return value


def bucket(env_name: str) -> str:
    """A layer bucket, for example ``bronze`` from ``BUCKET_BRONZE``."""
    return require(env_name)


def layer(env_name: str, *parts: str) -> str:
    """An ``s3a://`` path inside a layer bucket, without a trailing slash."""
    tail = "/".join(part.strip("/") for part in parts if part)
    return f"s3a://{bucket(env_name)}/{tail}" if tail else f"s3a://{bucket(env_name)}"


BUCKET_BY_NAMESPACE = {"bronze": "BUCKET_BRONZE", "silver": "BUCKET_SILVER", "gold": "BUCKET_GOLD"}


def table_location(namespace: str, *parts: str) -> str:
    """Where an Iceberg table lives: its namespace's own bucket (§15.4.2, ADR-024).

    The bucket already says which layer a table is in, so ``silver.customers`` lives at
    ``s3a://silver/customers``, and a Bronze CDC table keeps its source-system prefix
    (``s3a://bronze/payment/payments_cdc``).
    """
    if namespace not in BUCKET_BY_NAMESPACE:
        raise ConfigError(f"unknown namespace {namespace!r}; expected one of {sorted(BUCKET_BY_NAMESPACE)}")
    return layer(BUCKET_BY_NAMESPACE[namespace], *parts)
