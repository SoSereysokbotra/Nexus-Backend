"""processing.gold.gate: the DQ gate of spec §8.5, judged on the latest Silver run."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from ingestion.metadata.store import SilverRun
from processing.gold import gate

STARTED = datetime(2026, 12, 14, 10, 0, tzinfo=UTC)


class FakeMetadata:
    """The one read the gate needs (§8.5); the rest of MetadataStore is not involved."""

    def __init__(self, runs: dict[str, SilverRun]):
        self._runs = runs

    def latest_silver_run(self, entity: str) -> SilverRun | None:
        return self._runs.get(entity)


def run(entity: str, *, upserted: int, quarantined: int, run_id: str = "abc") -> SilverRun:
    return SilverRun(run_id, entity, STARTED, STARTED, upserted, quarantined)


def test_a_clean_input_passes_and_reports_its_rate():
    metadata = FakeMetadata({"payment.payments": run("payment.payments", upserted=190, quarantined=10)})
    (rate,) = gate.check(metadata, ["payment.payments"])
    assert rate.evaluated == 200
    assert rate.quarantined == 10
    assert rate.rate == pytest.approx(0.05)


def test_the_threshold_is_a_strict_upper_bound():
    """§8.5 fails above 5%, so exactly 5% still publishes."""
    metadata = FakeMetadata({"p.p": run("p.p", upserted=95, quarantined=5)})
    assert gate.check(metadata, ["p.p"])[0].rate == pytest.approx(0.05)
    with pytest.raises(gate.GateError):
        gate.check(FakeMetadata({"p.p": run("p.p", upserted=94, quarantined=6)}), ["p.p"])


def test_the_error_names_the_entity_and_the_numbers():
    metadata = FakeMetadata(
        {
            "payment.payments": run("payment.payments", upserted=90, quarantined=10),
            "policy.policies": run("policy.policies", upserted=100, quarantined=0),
        }
    )
    with pytest.raises(gate.GateError) as raised:
        gate.check(metadata, ["payment.payments", "policy.policies"])
    message = str(raised.value)
    assert "payment.payments 10/100 (10.00%)" in message
    assert "policy.policies" not in message  # only the inputs over the threshold
    assert "Gold is not published" in message


def test_an_entity_that_never_ran_blocks_gold():
    with pytest.raises(gate.GateError, match="no COMMITTED Silver run"):
        gate.check(FakeMetadata({}), ["payment.payments"])


def test_an_empty_run_is_not_a_division_by_zero():
    (rate,) = gate.check(FakeMetadata({"p.p": run("p.p", upserted=0, quarantined=0)}), ["p.p"])
    assert rate.rate == 0.0


def test_the_threshold_must_be_a_share():
    with pytest.raises(ValueError):
        gate.check(FakeMetadata({}), [], threshold=5)
    with pytest.raises(ValueError):
        gate.check(FakeMetadata({}), [], threshold=-0.1)


def test_the_job_reports_the_rate_as_a_json_line():
    metadata = FakeMetadata({"p.p": run("p.p", upserted=999, quarantined=1)})
    payload = gate.check(metadata, ["p.p"])[0].json()
    assert payload == {"entity": "p.p", "run_id": "abc", "evaluated": 1000, "quarantined": 1, "error_rate": 0.001}
