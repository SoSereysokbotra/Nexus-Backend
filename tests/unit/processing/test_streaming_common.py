"""Unit tests for streaming configuration, Debezium connector configs, and table helpers."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from ingestion import contracts
from processing.streaming import common

REPO_ROOT = Path(__file__).resolve().parents[3]


def test_checkpoint_and_dlq_paths_follow_storage_layout(monkeypatch):
    monkeypatch.setenv("BUCKET_PLATFORM", "plat-bkt")
    monkeypatch.setenv("BUCKET_BRONZE", "brz-bkt")
    assert common.checkpoint_path("stream_payments_cdc") == "s3a://plat-bkt/checkpoints/stream_payments_cdc"
    assert common.dlq_path("payments_cdc") == "s3a://brz-bkt/_dlq/payments_cdc"


def test_snapshots_table_validates_identifier():
    assert common._snapshots_table("lake.bronze.payments_cdc") == "lake.bronze.payments_cdc.snapshots"
    with pytest.raises(ValueError, match="invalid Iceberg table"):
        common._snapshots_table("lake.bronze.payments; DROP TABLE foo")


def test_debezium_connector_configs_match_spec():
    payments_cfg = json.loads((REPO_ROOT / "ingestion" / "debezium" / "payments-cdc.json").read_text("utf-8"))
    assert payments_cfg["name"] == "payments-cdc"
    pc = payments_cfg["config"]
    assert pc["plugin.name"] == "pgoutput"
    assert pc["snapshot.mode"] == "initial"
    assert pc["table.include.list"] == "public.payments"
    assert pc["topic.prefix"] == "nexus.payment_db"
    assert pc["tombstones.on.delete"] == "false"
    assert "change-me" not in json.dumps(payments_cfg)

    outbox_cfg = json.loads((REPO_ROOT / "ingestion" / "debezium" / "policy-outbox.json").read_text("utf-8"))
    assert outbox_cfg["name"] == "policy-outbox"
    oc = outbox_cfg["config"]
    assert oc["table.include.list"] == "public.outbox"
    assert oc["transforms.outbox.type"] == "io.debezium.transforms.outbox.EventRouter"
    assert oc["transforms.outbox.route.topic.replacement"] == "nexus.policy.events"
    for header in ("event_id", "event_type", "event_version", "occurred_at"):
        assert f":header:{header}" in oc["transforms.outbox.table.fields.additional.placement"]
    # The payload must reach Kafka as the service wrote it: expanding it turns 120.50 into 120.5.
    assert "transforms.outbox.table.expand.json.payload" not in oc
    assert oc["value.converter"] == "org.apache.kafka.connect.storage.StringConverter"


@pytest.mark.parametrize("name", ["payments-cdc", "policy-outbox"])
def test_a_source_connector_stops_on_a_bad_record_instead_of_skipping_it(name):
    """Connect has no dead-letter queue for source connectors: "all" would drop the record silently."""
    config = json.loads((REPO_ROOT / "ingestion" / "debezium" / f"{name}.json").read_text("utf-8"))["config"]
    assert config["errors.tolerance"] == "none"
    assert not [key for key in config if key.startswith("errors.deadletterqueue")]


def test_a_batch_id_names_the_query_its_checkpoint_and_the_epoch():
    first = common.batch_id("stream_payments_cdc", "a438b9b5-6e71-42bb", 0)
    assert first == "stream_payments_cdc:a438b9b5:0"
    assert first != common.batch_id("stream_payments_cdc", "0c1d2e3f-6e71-42bb", 0), "a new checkpoint restarts at 0"


def test_policy_events_contract_matches_silver_conventions():
    contract = contracts.load("policy.policy_events")
    assert contract.kind == "outbox"
    assert contract.batch_enabled is False
    assert contract.primary_key == ("event_id",)
    assert contract.watermark == "occurred_at"
