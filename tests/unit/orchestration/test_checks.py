"""Unit tests for the orchestration checks (spec §9.1, §9.2)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest

from ingestion.metadata.store import SilverRun
from orchestration import checks


def test_validate_backfill_maps_contract_to_silver_table():
    result = checks.validate_backfill("crm.customers", "2026-12-13T00:00:00Z", "2026-12-16T00:00:00Z")
    assert result == {
        "entity": "crm.customers",
        "silver_table": "customers",
        "window_start": "2026-12-13T00:00:00Z",
        "window_end": "2026-12-16T00:00:00Z",
    }


@pytest.mark.parametrize(
    ("entity", "start", "end", "message"),
    [
        ("payment.payments", "2026-12-13T00:00:00Z", "2026-12-16T00:00:00Z", "not batch-fed"),
        ("crm.customers", "2026-12-16T00:00:00Z", "2026-12-13T00:00:00Z", "window start must be before"),
        ("crm.customers", "2026-12-16T00:00:00", "2026-12-17T00:00:00", "timezone-aware"),
        ("crm.nope", "2026-12-13T00:00:00Z", "2026-12-16T00:00:00Z", "contract"),
    ],
)
def test_validate_backfill_rejects_bad_parameters(entity, start, end, message):
    with pytest.raises(ValueError, match=message):
        checks.validate_backfill(entity, start, end)


class _FakeMetadata:
    def __init__(self, runs, batches=None):
        self.runs = runs
        self.batches = batches or {}

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def latest_silver_run(self, entity):
        return self.runs.get(entity)

    def latest_committed_batch_finished(self, source_system, source_entity):
        return self.batches.get(f"{source_system}.{source_entity}")


def _healthy_stream(monkeypatch):
    monkeypatch.setattr(
        checks.healthcheck,
        "check_stream",
        lambda stream, **_: {"healthy": True, "lag": 0, "reasons": [], "checkpoint": "fresh"},
    )


def _run(entity: str, finished_at: datetime) -> SilverRun:
    return SilverRun(
        run_id="r", entity=entity, started_at=finished_at, finished_at=finished_at, rows_upserted=10, rows_quarantined=0
    )


def test_freshness_fails_on_a_stale_or_missing_input(monkeypatch):
    now = datetime(2026, 12, 16, 6, 0, tzinfo=UTC)
    fresh = now - timedelta(minutes=5)
    runs = {entity: _run(entity, fresh) for entity in checks.GOLD_INPUTS if entity != "claims.claims"}
    monkeypatch.setattr(checks, "MetadataStore", lambda: _FakeMetadata(runs))
    _healthy_stream(monkeypatch)
    with pytest.raises(RuntimeError, match=r"claims\.claims: no COMMITTED Silver run or extraction batch"):
        checks.silver_freshness(60, now=now)


def test_freshness_passes_for_recent_runs_and_ignores_optional_input(monkeypatch):
    now = datetime(2026, 12, 16, 6, 0, tzinfo=UTC)
    fresh = now - timedelta(minutes=5)
    runs = {entity: _run(entity, fresh) for entity in checks.GOLD_INPUTS}
    # An old but present optional stream input must not block the daily publish.
    runs["policy.policy_events"] = _run("policy.policy_events", now - timedelta(days=1))
    monkeypatch.setattr(checks, "MetadataStore", lambda: _FakeMetadata(runs))
    _healthy_stream(monkeypatch)
    result = checks.silver_freshness(60, now=now)
    assert result["status"] == "OK"
    assert {item["entity"] for item in result["inputs"]} == set(checks.GOLD_INPUTS)
    statuses = {item["entity"]: item["status"] for item in result["inputs"]}
    assert statuses["external.country_region"] == "reference"
    assert statuses["crm.customers"] == "ok"


def test_freshness_uses_recent_empty_extraction_batch(monkeypatch):
    now = datetime(2026, 12, 16, 6, 0, tzinfo=UTC)
    old = now - timedelta(days=1)
    fresh = now - timedelta(minutes=10)
    runs = {entity: _run(entity, old) for entity in checks.GOLD_INPUTS}
    batches = {entity: fresh for entity in checks.GOLD_INPUTS if entity != "payment.payments"}
    monkeypatch.setattr(checks, "MetadataStore", lambda: _FakeMetadata(runs, batches))
    _healthy_stream(monkeypatch)
    result = checks.silver_freshness(60, now=now)
    assert result["status"] == "OK"


def test_freshness_fails_when_stream_is_unhealthy(monkeypatch):
    now = datetime(2026, 12, 16, 6, 0, tzinfo=UTC)
    fresh = now - timedelta(minutes=5)
    runs = {entity: _run(entity, fresh) for entity in checks.GOLD_INPUTS}
    monkeypatch.setattr(checks, "MetadataStore", lambda: _FakeMetadata(runs))
    monkeypatch.setattr(
        checks.healthcheck,
        "check_stream",
        lambda stream, **_: {"healthy": False, "lag": 20_000, "reasons": ["consumer lag 20000 > 10000"]},
    )
    with pytest.raises(RuntimeError, match=r"payment\.payments: stream unhealthy"):
        checks.silver_freshness(60, now=now)


@pytest.mark.parametrize(
    ("files", "expected"),
    [({}, False), ({"customers": []}, False), ({"claims": ["claims/claims/part-00000.parquet"]}, True)],
)
def test_silver_is_pending_only_when_a_batch_has_files(monkeypatch, files, expected):
    """An empty batch is committed without files; it triggers the DAG but there is nothing to load."""

    class Metadata(_FakeMetadata):
        def pending_batches(self, _system, entity):
            return [SimpleNamespace(files=files[entity])] if entity in files else []

    monkeypatch.setattr(checks, "MetadataStore", lambda: Metadata({}))
    assert checks.silver_has_pending() is expected
