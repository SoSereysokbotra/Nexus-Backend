"""processing.gold.publications: the gold_publishes row for each outcome (§7.4, §8.5)."""

from __future__ import annotations

from datetime import UTC, date, datetime

import pytest

from processing.gold.publications import BLOCKED_PREFIX, outcome, publish_id

AS_OF = date(2026, 12, 16)
STARTED = datetime(2026, 12, 17, 2, 0, tzinfo=UTC)
SUMMARY = {
    "dataset": "claims_analytics",
    "status": "PUBLISHED",
    "snapshot_id": 1679080170936965764,
    "rows": 304,
    "excluded": {"orphan_claims": 3},
    "gate": [{"entity": "claims.claims", "error_rate": 0.0016}],
}


def test_a_published_dataset_keeps_its_snapshot_rows_and_exclusions():
    row = outcome(
        "claims_analytics",
        job_id="j1",
        as_of=AS_OF,
        started_at=STARTED,
        summary=SUMMARY,
        error=None,
        pipeline_run_id="r1",
    )
    assert (row.status, row.snapshot_id, row.row_count) == ("PUBLISHED", 1679080170936965764, 304)
    assert row.excluded == {"orphan_claims": 3}
    assert row.gate == SUMMARY["gate"]
    assert row.error is None
    assert row.pipeline_run_id == "r1"


def test_a_gate_refusal_is_blocked_with_the_gate_message():
    row = outcome(
        "customer_360",
        job_id="j1",
        as_of=AS_OF,
        started_at=STARTED,
        summary=None,
        error=BLOCKED_PREFIX + "error rate over 5.00%: crm.customers 7/100 (7.00%)",
        pipeline_run_id=None,
    )
    assert row.status == "BLOCKED"
    assert row.error == "error rate over 5.00%: crm.customers 7/100 (7.00%)"
    assert row.snapshot_id is None


def test_any_other_error_is_a_failure():
    row = outcome(
        "customer_360",
        job_id="j1",
        as_of=AS_OF,
        started_at=STARTED,
        summary=None,
        error="OSError: boom",
        pipeline_run_id=None,
    )
    assert (row.status, row.error) == ("FAILED", "OSError: boom")


def test_an_outcome_needs_a_summary_or_an_error():
    with pytest.raises(ValueError, match="summary or an error"):
        outcome(
            "customer_360", job_id="j1", as_of=AS_OF, started_at=STARTED, summary=None, error=None, pipeline_run_id=None
        )


def test_the_id_is_stable_and_differs_per_attempt():
    assert publish_id("x", AS_OF, STARTED) == publish_id("x", AS_OF, STARTED)
    assert publish_id("x", AS_OF, STARTED) != publish_id("x", AS_OF, STARTED.replace(minute=1))
    assert len(publish_id("x", AS_OF, STARTED)) == 16
