"""Best-effort Pushgateway metrics for batch and streaming jobs (spec §12.1).

Pushgateway keeps the last value pushed for a group after the job exits, so batch jobs push
last-run gauges (records, bytes, duration, last success time), not cumulative counters.
Monitoring is optional: when ``PUSHGATEWAY_URL`` is unset or unreachable, pushing does nothing
and the job continues. Containers in the compose files set the URL; host-side ``uv run`` jobs
do not.
"""

from __future__ import annotations

import logging
import os
import time
import urllib.parse
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field

try:
    import httpx
except ImportError:  # pragma: no cover - optional in environments without httpx (push is then skipped)
    httpx = None  # type: ignore[assignment, unused-ignore]

log = logging.getLogger("ingestion.metrics")
PUSHGATEWAY_URL_ENV = "PUSHGATEWAY_URL"
PUSH_TIMEOUT_S = 2.0
# When a push fails (for example monitoring is off and Docker DNS rejects the name), stop
# trying for this long. Streaming jobs push after every micro-batch, so repeated 2 s waits
# would add up in Spark's listener queue.
FAILURE_SKIP_S = 180.0
_skip_until = 0.0
_failure_logged = False

# Metric names are the Prometheus names from spec §12.1. Batch-pushed values are gauges of the
# last run: Pushgateway holds one value per series, so a counter would reset or add up wrongly.

EXTRACT_JOB = "edl_extract"
EXTRACT_RETRIES_JOB = "edl_extract_retries"
PIPELINE_JOB = "edl_pipeline"
DQ_JOB = "edl_dq"
STREAM_LATENCY_JOB = "edl_stream"
STREAM_PROGRESS_JOB = "edl_stream_progress"
SCHEMA_DRIFT_JOB = "edl_schema_drift"


@dataclass(frozen=True)
class Sample:
    """One Prometheus sample line; ``kind`` None skips the TYPE line (summary _sum/_count)."""

    name: str
    value: int | float
    labels: Mapping[str, str] = field(default_factory=dict)
    kind: str | None = "gauge"


def _escape_label_value(value: str) -> str:
    return value.replace("\\", "\\\\").replace("\n", "\\n").replace('"', '\\"')


def _format_value(value: int | float) -> str:
    if isinstance(value, bool):
        return "1" if value else "0"
    if isinstance(value, int):
        return str(value)
    return repr(float(value))


def format_samples(samples: Sequence[Sample]) -> str:
    """Prometheus text exposition format (version 0.0.4)."""
    lines: list[str] = []
    seen: set[str] = set()
    for sample in samples:
        if sample.kind is not None and sample.name not in seen:
            seen.add(sample.name)
            lines.append(f"# TYPE {sample.name} {sample.kind}")
        if sample.labels:
            selector = (
                "{"
                + ",".join(f'{key}="{_escape_label_value(str(value))}"' for key, value in sample.labels.items())
                + "}"
            )
        else:
            selector = ""
        lines.append(f"{sample.name}{selector} {_format_value(sample.value)}")
    return "\n".join(lines) + "\n"


def push(
    job: str,
    samples: Sequence[Sample],
    *,
    grouping: Mapping[str, str] | None = None,
    base_url: str | None = None,
) -> bool:
    """PUT one metric group to Pushgateway; returns False (and never raises) on any failure."""
    global _skip_until, _failure_logged
    url = (base_url if base_url is not None else os.environ.get(PUSHGATEWAY_URL_ENV, "")).strip()
    if not url or not samples or httpx is None:
        return False
    if time.monotonic() < _skip_until:
        return False
    path = ["metrics", "job", urllib.parse.quote(job, safe="")]
    for key, value in (grouping or {}).items():
        path.extend([urllib.parse.quote(str(key), safe=""), urllib.parse.quote(str(value), safe="")])
    target = f"{url.rstrip('/')}/" + "/".join(path)
    try:
        response = httpx.put(
            target,
            content=format_samples(samples).encode("utf-8"),
            headers={"Content-Type": "text/plain; version=0.0.4; charset=utf-8"},
            timeout=PUSH_TIMEOUT_S,
        )
        response.raise_for_status()
    except Exception as err:  # noqa: BLE001 - monitoring is optional, never fail the job
        _skip_until = time.monotonic() + FAILURE_SKIP_S
        if not _failure_logged:
            _failure_logged = True
            log.warning("pushgateway unreachable (%s); skipping pushes for %ds", err, int(FAILURE_SKIP_S))
        return False
    _skip_until = 0.0
    _failure_logged = False
    return True


def reset_backoff() -> None:
    """Clear the failure skip (used by tests)."""
    global _skip_until, _failure_logged
    _skip_until = 0.0
    _failure_logged = False


def pipeline_name(stage: str, name: str) -> str:
    return f"{stage}.{name}"


def record_pipeline(pipeline: str, duration_s: float | None, *, stage: str, success: bool = True) -> None:
    """Last-run duration and last success time of one pipeline (job ``edl_pipeline``)."""
    if not success:
        # Replacing the group without the timestamp would make the freshness series vanish.
        return
    samples = [Sample("edl_pipeline_last_success_timestamp", time.time())]
    if duration_s is not None:
        samples.insert(0, Sample("edl_batch_duration_seconds", duration_s, {"stage": stage}))
    push(PIPELINE_JOB, samples, grouping={"pipeline": pipeline})


def record_extraction(
    *,
    source: str,
    entity: str,
    pipeline: str,
    records: int,
    bytes_written: int,
    duration_s: float,
    retries: Mapping[str, int] | None = None,
    success: bool = True,
) -> None:
    """Last-run extractor metrics: records/bytes (job ``edl_extract``), retries, pipeline time."""
    push(
        EXTRACT_JOB,
        [
            Sample("edl_ingest_records_last_run", records),
            Sample("edl_ingest_bytes_last_run", bytes_written),
        ],
        grouping={"source": source, "entity": entity},
    )
    if retries is not None:
        push(
            EXTRACT_RETRIES_JOB,
            [
                Sample("edl_api_extract_retries_last_run", count, {"reason": reason})
                for reason, count in sorted(retries.items())
            ],
            grouping={"source": source},
        )
    record_pipeline(pipeline, duration_s, stage="extract", success=success)


def record_schema_drift(*, source: str, entity: str, counts: Mapping[str, int]) -> None:
    """Columns that differ from the contract, by kind, at the last extraction (job ``edl_schema_drift``).

    Pushed on every checked batch, zeros included, so the drift alerts clear once the source and
    the contract agree again (spec §11, §12.2).
    """
    push(
        SCHEMA_DRIFT_JOB,
        [Sample("edl_schema_drift_columns", count, {"change": kind}) for kind, count in sorted(counts.items())],
        grouping={"source": source, "entity": entity},
    )


def record_dq(
    *,
    entity: str,
    counts: Sequence[tuple[str, int, int]],
    quarantine_open: int | None = None,
    severities: Mapping[str, str] | None = None,
) -> None:
    """Last-run DQ rule counts and OPEN quarantine rows for one entity (job ``edl_dq``).

    ``severities`` maps a rule id to its severity (``error`` or ``warn``); a rule with no
    entry is reported as ``warn``, as the DQ gate does. The label lets alerts count error
    rules only without hard-coded rule ids.
    """
    severity_by_rule = severities or {}
    samples: list[Sample] = []
    for rule_id, passed, failed in counts:
        severity = severity_by_rule.get(rule_id, "warn")
        labels = {"rule_id": rule_id, "outcome": "passed", "severity": severity}
        samples.append(Sample("edl_dq_records_last_run", passed, labels))
        samples.append(Sample("edl_dq_records_last_run", failed, {**labels, "outcome": "failed"}))
    if quarantine_open is not None:
        samples.append(Sample("edl_quarantine_open", quarantine_open))
    push(DQ_JOB, samples, grouping={"entity": entity})


def record_stream_latency(stream: str, latency: Mapping[str, float | int | None]) -> None:
    """Per-micro-batch event latency summary (p50, p95, count, sum) of one stream."""
    if not latency:
        return
    p50 = latency.get("p50_s")
    p95 = latency.get("p95_s")
    if p50 is None or p95 is None:
        return
    samples = [
        Sample("edl_stream_event_latency_seconds", float(p50), {"quantile": "0.5"}, "summary"),
        Sample("edl_stream_event_latency_seconds", float(p95), {"quantile": "0.95"}, None),
        Sample("edl_stream_event_latency_seconds_sum", float(latency.get("sum_s") or 0.0), {}, None),
        Sample("edl_stream_event_latency_seconds_count", int(latency.get("events") or 0), {}, None),
    ]
    push(STREAM_LATENCY_JOB, samples, grouping={"stream": stream})


def record_stream_progress(
    stream: str,
    *,
    progress_ts: float,
    lag_events: int | None,
    duration_s: float | None = None,
) -> None:
    """Stream progress timestamp, Kafka source lag and last success (from Spark progress)."""
    progress_samples = [Sample("edl_stream_last_progress_timestamp", progress_ts)]
    if lag_events is not None:
        progress_samples.append(Sample("edl_stream_lag_events", lag_events))
    push(STREAM_PROGRESS_JOB, progress_samples, grouping={"stream": stream})
    record_pipeline(pipeline_name("stream", stream), duration_s, stage="stream", success=True)


def record_stream_idle(stream: str, *, idle_ts: float) -> None:
    """An idle stream is alive and caught up: progress now, lag 0 (spec §12.1).

    Since Spark 3.5 an idle query reports ``QueryIdleEvent`` instead of a progress event, so
    without this push ``edl_stream_last_progress_timestamp`` stops while the stream is healthy
    and ``StreamingStalled`` fires on a quiet stream (found by the M6 F4 chaos test). Only the
    progress group is replaced: the pipeline group keeps its last real batch duration.
    """
    samples = [Sample("edl_stream_last_progress_timestamp", idle_ts), Sample("edl_stream_lag_events", 0)]
    push(STREAM_PROGRESS_JOB, samples, grouping={"stream": stream})
