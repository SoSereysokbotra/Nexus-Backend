"""processing.common.paths: object-store locations from the environment (spec §6.1, ADR-024)."""

from __future__ import annotations

import pytest

from processing.common import paths


@pytest.fixture
def buckets(monkeypatch):
    monkeypatch.setenv("BUCKET_BRONZE", "bronze")
    monkeypatch.setenv("BUCKET_SILVER", "silver")
    monkeypatch.setenv("BUCKET_GOLD", " gold ")


def test_a_table_lives_in_its_namespace_bucket(buckets):
    assert paths.table_location("silver", "customers") == "s3a://silver/customers"
    assert paths.table_location("bronze", "payment", "/payments_cdc/") == "s3a://bronze/payment/payments_cdc"
    assert paths.table_location("gold", "monthly_revenue_v2") == "s3a://gold/monthly_revenue_v2"


def test_a_layer_without_parts_is_the_bucket_itself(buckets):
    assert paths.layer("BUCKET_SILVER") == "s3a://silver"
    assert paths.layer("BUCKET_SILVER", "", "x") == "s3a://silver/x"


def test_a_missing_bucket_setting_is_named(monkeypatch):
    monkeypatch.delenv("BUCKET_PLATFORM", raising=False)
    with pytest.raises(paths.ConfigError, match="BUCKET_PLATFORM is not set"):
        paths.bucket("BUCKET_PLATFORM")


def test_an_unknown_namespace_is_refused(buckets):
    with pytest.raises(paths.ConfigError, match="unknown namespace 'platinum'"):
        paths.table_location("platinum", "x")


def test_a_layer_root_moves_that_layer_only(buckets, monkeypatch):
    monkeypatch.setenv("LAKE_ROOT_SILVER", "hdfs://namenode:8020/silver/")
    monkeypatch.setenv("LAKE_ROOT_GOLD", "  ")
    assert paths.layer("BUCKET_SILVER") == "hdfs://namenode:8020/silver"
    assert paths.table_location("silver", "customers") == "hdfs://namenode:8020/silver/customers"
    assert paths.table_location("gold", "claims_analytics") == "s3a://gold/claims_analytics"
    assert paths.layer("BUCKET_BRONZE", "payment", "x.parquet") == "s3a://bronze/payment/x.parquet"


def test_a_layer_root_does_not_need_the_bucket_name(monkeypatch):
    monkeypatch.delenv("BUCKET_PLATFORM", raising=False)
    monkeypatch.setenv("LAKE_ROOT_PLATFORM", "hdfs://namenode:8020/platform")
    assert paths.layer("BUCKET_PLATFORM", "checkpoints", "q") == "hdfs://namenode:8020/platform/checkpoints/q"
