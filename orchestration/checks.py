"""Small platform checks and maintenance tasks called by Airflow DAGs (spec §9).

Run on the host or inside the Airflow container:

    python -m orchestration.checks freshness
    python -m orchestration.checks gate
    python -m orchestration.checks clean-staging
    python -m orchestration.checks validate-backfill --entity crm.customers \\
        --start 2026-12-13T00:00:00Z --end 2026-12-16T00:00:00Z
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from datetime import UTC, datetime, timedelta
from typing import Any

import boto3
from botocore.config import Config

from ingestion import contracts
from ingestion.metadata.store import MetadataStore
from orchestration import healthcheck
from orchestration.common import SILVER_ENTITIES
from processing.gold import gate

# Every Silver entity a Gold dataset reads. policy.policy_events is optional: the
# policy_performance dataset can run before the first policy event arrives.
GOLD_INPUTS: tuple[str, ...] = (
    "crm.customers",
    "external.country_region",
    "policy.policies",
    "payment.payments",
    "claims.claims",
)
OPTIONAL_INPUTS: tuple[str, ...] = ("policy.policy_events",)
STREAM_INPUTS: dict[str, str] = {"payment.payments": "payments"}
STAGING_PREFIX = "_staging/"
DEFAULT_STAGING_AGE = timedelta(days=1)


def silver_freshness(max_age_minutes: int | None = None, *, now: datetime | None = None) -> dict[str, object]:
    """Fail when a Gold input is stale (spec §9.2).

    A batch input is fresh when its latest Silver run or latest COMMITTED extraction
    batch finished within the SLA (a 0-row extraction still proves the source is current).
    A streaming input is fresh when its stream is healthy and caught up (lag 0 may mean no
    business changes, so an old checkpoint is not stale by itself). Reference file data
    changes only when a file lands and is not on a time SLA.
    """
    limit = max_age_minutes if max_age_minutes is not None else int(os.environ.get("SILVER_FRESHNESS_MINUTES", "120"))
    max_age = timedelta(minutes=limit)
    current = now or datetime.now(UTC)
    checked: list[dict[str, object]] = []
    stale: list[str] = []
    with MetadataStore() as metadata:
        # Optional stream inputs (policy_events) are not freshness gates: they only change
        # when a business event happens, so a quiet day is not stale Silver.
        for entity in GOLD_INPUTS:
            contract = contracts.load(entity)
            if contract.kind == "file":
                checked.append({"entity": entity, "status": "reference"})
                continue
            if not contract.batch_enabled:
                stream_name = STREAM_INPUTS.get(entity)
                if stream_name is None:
                    stale.append(f"{entity}: no streaming health check configured")
                    checked.append({"entity": entity, "status": "missing"})
                    continue
                stream = next(s for s in healthcheck.STREAMS if s.name == stream_name)
                report = healthcheck.check_stream(stream, now=current, max_lag=None)
                ok = bool(report.get("healthy"))
                checked.append(
                    {
                        "entity": entity,
                        "status": "ok" if ok else "stale",
                        "stream_lag": report.get("lag"),
                    }
                )
                if not ok:
                    stale.append(f"{entity}: stream unhealthy ({', '.join(report.get('reasons', []))})")
                continue
            run = metadata.latest_silver_run(entity)
            run_finished = run.finished_at if run is not None else None
            batch_finished = metadata.latest_committed_batch_finished(contract.source_system, contract.source_entity)
            candidates = [finished for finished in (run_finished, batch_finished) if finished is not None]
            if not candidates:
                stale.append(f"{entity}: no COMMITTED Silver run or extraction batch")
                checked.append({"entity": entity, "status": "missing"})
                continue
            finished = max(candidates)
            age = (current - finished).total_seconds()
            ok = age <= max_age.total_seconds()
            checked.append(
                {
                    "entity": entity,
                    "status": "ok" if ok else "stale",
                    "finished_at": finished.isoformat(),
                    "age_s": round(age, 1),
                }
            )
            if not ok:
                stale.append(f"{entity}: latest Silver or extraction activity is older than {limit} min")
    if stale:
        raise RuntimeError("Silver is stale: " + "; ".join(stale))
    return {"status": "OK", "max_age_minutes": limit, "inputs": checked}


def silver_has_pending() -> bool:
    """True when any batch-fed entity has committed Bronze files that Silver has not loaded.

    Each committed batch triggers ``build_silver``, so several runs can start for the work the
    first one did. The answer covers all entities together, never one table: a build with no
    pending batch still re-checks orphans, which a parent loaded in the same run may resolve (§8.3).
    """
    with MetadataStore() as metadata:
        for _, name in SILVER_ENTITIES:
            contract = contracts.load(name)
            if any(b.files for b in metadata.pending_batches(contract.source_system, contract.source_entity)):
                return True
    return False


def dq_gate(threshold: float = gate.GATE_THRESHOLD) -> dict[str, object]:
    """The §8.5 DQ gate over the latest Silver runs; raises GateError when blocked."""
    with MetadataStore() as metadata:
        rates = gate.check(metadata, GOLD_INPUTS, optional=OPTIONAL_INPUTS, threshold=threshold)
    return {"status": "OK", "threshold": threshold, "inputs": [rate.json() for rate in rates]}


def _s3_client():
    endpoint = os.environ.get("S3_ENDPOINT_HOST", "").strip() or os.environ.get("S3_ENDPOINT", "")
    if not endpoint:
        raise RuntimeError("S3_ENDPOINT or S3_ENDPOINT_HOST must be set")
    access = os.environ.get("S3_ACCESS_KEY_MAINTENANCE")
    secret = os.environ.get("S3_SECRET_KEY_MAINTENANCE")
    if not access or not secret:
        raise RuntimeError("S3_ACCESS_KEY_MAINTENANCE / S3_SECRET_KEY_MAINTENANCE must be set")
    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name=os.environ.get("S3_REGION", "us-east-1"),
        aws_access_key_id=access,
        aws_secret_access_key=secret,
        config=Config(
            s3={"addressing_style": "path"},
            retries={"max_attempts": 3, "mode": "standard"},
            connect_timeout=5,
            read_timeout=60,
        ),
    )


def landing_has_files() -> bool:
    """True when the landing zone holds at least one delivered external file."""
    client = _s3_client()
    bucket = os.environ.get("BUCKET_LANDING", "landing")
    response = client.list_objects_v2(Bucket=bucket, Prefix="external/", MaxKeys=1)
    return any(not item["Key"].endswith("/") for item in response.get("Contents", []))


def clean_staging(age: timedelta = DEFAULT_STAGING_AGE, *, now: datetime | None = None) -> dict[str, object]:
    """Delete stale ``_staging/`` objects in the Bronze bucket (crashed batch attempts)."""
    client = _s3_client()
    bucket = os.environ.get("BUCKET_BRONZE", "bronze")
    cutoff = (now or datetime.now(UTC)) - age
    deleted: list[str] = []
    paginator = client.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=STAGING_PREFIX):
        old = [item["Key"] for item in page.get("Contents", []) if item["LastModified"] < cutoff]
        for start in range(0, len(old), 1000):
            keys = old[start : start + 1000]
            client.delete_objects(Bucket=bucket, Delete={"Objects": [{"Key": key} for key in keys], "Quiet": True})
            deleted.extend(keys)
    return {"status": "OK", "bucket": bucket, "deleted": len(deleted), "keys": deleted}


def validate_backfill(entity: str, start: str, end: str) -> dict[str, str]:
    """Validate the manual backfill parameters; returns the resolved Silver table and window."""
    from ingestion import contracts

    try:
        contract = contracts.load(entity)
    except contracts.ContractError as exc:
        raise ValueError(str(exc)) from None
    if not contract.batch_enabled:
        raise ValueError(f"{entity} is not batch-fed (stream owns it, ADR-005)")
    table = ENTITY_BY_CONTRACT.get(entity)
    if table is None:
        raise ValueError(f"{entity} is not a batch-fed entity with a Silver build ({', '.join(ENTITY_BY_CONTRACT)})")
    try:
        start_at = datetime.fromisoformat(start.replace("Z", "+00:00"))
        end_at = datetime.fromisoformat(end.replace("Z", "+00:00"))
    except ValueError as exc:
        raise ValueError(f"invalid window: {exc}") from None
    if start_at.tzinfo is None or end_at.tzinfo is None:
        raise ValueError("window bounds must be timezone-aware ISO-8601 instants")
    if start_at >= end_at:
        raise ValueError("window start must be before window end")
    return {
        "entity": entity,
        "silver_table": table,
        "window_start": start,
        "window_end": end,
    }


ENTITY_BY_CONTRACT: dict[str, str] = {
    "external.country_region": "country_region",
    "crm.customers": "customers",
    "policy.policies": "policies",
    "claims.claims": "claims",
}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="orchestration.checks", description=__doc__)
    sub = parser.add_subparsers(dest="command", required=True)
    fresh = sub.add_parser("freshness", help="fail when a Gold input's latest Silver run is stale")
    fresh.add_argument("--max-age-minutes", type=int, default=None)
    sub.add_parser("gate", help="run the §8.5 DQ gate")
    clean = sub.add_parser("clean-staging", help="delete stale Bronze _staging/ objects")
    clean.add_argument("--days", type=float, default=DEFAULT_STAGING_AGE.total_seconds() / 86400)
    backfill = sub.add_parser("validate-backfill", help="validate backfill_entity DAG parameters")
    backfill.add_argument("--entity", required=True)
    backfill.add_argument("--start", required=True)
    backfill.add_argument("--end", required=True)
    args = parser.parse_args(argv)

    result: dict[str, Any]
    try:
        if args.command == "freshness":
            result = silver_freshness(args.max_age_minutes)
        elif args.command == "gate":
            result = dq_gate()
        elif args.command == "clean-staging":
            result = clean_staging(timedelta(days=args.days))
        elif args.command == "validate-backfill":
            result = validate_backfill(args.entity, args.start, args.end)
        else:  # pragma: no cover - argparse enforces the choices
            parser.error("unknown command")
    except Exception as exc:  # noqa: BLE001 - the CLI turns any failure into a message and exit code
        print(json.dumps({"status": "FAILED", "error": f"{type(exc).__name__}: {exc}"}), file=sys.stderr)
        return 1
    print(json.dumps(result, default=str, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    sys.exit(main())
