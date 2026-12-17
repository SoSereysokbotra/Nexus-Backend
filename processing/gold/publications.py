"""What the Gold job logs in ``platform_meta.gold_publishes`` for each dataset (§7.4, §8.5).

Kept apart from ``build.py`` so it needs no Spark: one row per dataset per run, whatever the
outcome, so a refused publish is as visible as a published one.
"""

from __future__ import annotations

import hashlib
from datetime import date, datetime
from typing import Any

from ingestion.metadata.store import GoldPublish

# The Gold job marks a gate refusal with this prefix, so a refusal and a crash stay apart.
BLOCKED_PREFIX = "BLOCKED: "


def publish_id(dataset: str, as_of: date, started_at: datetime) -> str:
    return hashlib.sha256(f"{dataset}|{as_of.isoformat()}|{started_at.isoformat()}".encode()).hexdigest()[:16]


def outcome(
    dataset: str,
    *,
    job_id: str,
    as_of: date,
    started_at: datetime,
    summary: dict[str, Any] | None,
    error: str | None,
    pipeline_run_id: str | None,
) -> GoldPublish:
    """PUBLISHED from the job's summary line; otherwise BLOCKED (gate) or FAILED (anything else)."""
    common: dict[str, Any] = {
        "publish_id": publish_id(dataset, as_of, started_at),
        "job_id": job_id,
        "dataset": dataset,
        "as_of_date": as_of,
        "started_at": started_at,
        "pipeline_run_id": pipeline_run_id,
    }
    if summary is not None:
        return GoldPublish(
            **common,
            status="PUBLISHED",
            snapshot_id=summary["snapshot_id"],
            row_count=summary["rows"],
            excluded=summary["excluded"],
            gate=summary["gate"],
        )
    if error is None:
        raise ValueError(f"{dataset}: an outcome needs a summary or an error")
    if error.startswith(BLOCKED_PREFIX):
        return GoldPublish(**common, status="BLOCKED", error=error.removeprefix(BLOCKED_PREFIX))
    return GoldPublish(**common, status="FAILED", error=error)
