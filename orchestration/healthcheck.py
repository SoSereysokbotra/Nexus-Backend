"""Streaming health check for Airflow (spec §9.1, F4, ADR-012).

For both streams it checks:
- the Debezium connector and its tasks are RUNNING (Kafka Connect REST API);
- the Spark streaming query has written a progress checkpoint recently;
- the consumer lag: latest Kafka offsets minus the checkpointed offsets.

A stream that is not healthy is restarted once (compose service + connector) and given
``RECOVERY_SECONDS`` to recover; the check then fails if it is still unhealthy, which alerts
through Airflow's failed task.

CLI: ``python -m orchestration.healthcheck``
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from functools import partial
from typing import Any

import boto3
import httpx
from botocore.config import Config

from orchestration.common import compose_project

DEFAULT_CONNECT_URL = "http://kafka-connect:8083"
DEFAULT_STALE_SECONDS = 300
DEFAULT_MAX_LAG = 10_000
# How long a restarted stream may take to become healthy: the connector needs a few seconds and
# Spark about half a minute, plus its first micro-batch. Must fit in the task timeout (4 min).
RECOVERY_SECONDS = 120
RECOVERY_POLL_SECONDS = 5


@dataclass(frozen=True)
class Stream:
    name: str
    query_name: str
    connector: str
    topic: str
    service: str  # compose service in the streaming-jobs profile


STREAMS: tuple[Stream, ...] = (
    Stream(
        "payments", "stream_payments_cdc", "payments-cdc", "nexus.payment_db.public.payments", "stream-payments-cdc"
    ),
    Stream("policy_events", "stream_policy_events", "policy-outbox", "nexus.policy.events", "stream-policy-events"),
)


def _connect_url() -> str:
    return os.environ.get("KAFKA_CONNECT_URL", DEFAULT_CONNECT_URL).rstrip("/")


def _s3_client():
    endpoint = os.environ.get("S3_ENDPOINT_HOST", "").strip() or os.environ.get("S3_ENDPOINT", "")
    access = os.environ.get("S3_ACCESS_KEY_MAINTENANCE")
    secret = os.environ.get("S3_SECRET_KEY_MAINTENANCE")
    if not endpoint or not access or not secret:
        raise RuntimeError("S3 endpoint and maintenance credentials must be set")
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
            read_timeout=30,
        ),
    )


def connector_state(
    connector: str, *, client: httpx.Client | None = None, base_url: str | None = None
) -> dict[str, Any]:
    """The connector state and its tasks' states from Kafka Connect."""
    url = (base_url or _connect_url()).rstrip("/")
    owns = client is None
    client = client or httpx.Client(timeout=10)
    try:
        response = client.get(f"{url}/connectors/{connector}/status")
        response.raise_for_status()
        payload = response.json()
    finally:
        if owns:
            client.close()
    tasks = payload.get("tasks", [])
    return {
        "connector": payload.get("connector", {}).get("state"),
        "tasks": [task.get("state") for task in tasks],
        "running": payload.get("connector", {}).get("state") == "RUNNING"
        and bool(tasks)
        and all(task.get("state") == "RUNNING" for task in tasks),
    }


def _parse_offsets(body: bytes, topic: str) -> dict[int, int]:
    """Parse a Spark Structured Streaming offsets file; returns partition -> offset.

    Spark v1 files have a header line, a metadata JSON line, then one offsets JSON
    line keyed by topic (``{"topic": {"0": 10}}``). Older/fixture shapes wrap the
    offsets under ``offsets`` or ``data``; accept those too.
    """
    lines = body.decode("utf-8").strip().splitlines()
    if len(lines) < 2:
        return {}
    payload = json.loads(lines[-1])
    if topic in payload and isinstance(payload[topic], dict):
        per_topic = payload[topic]
    else:
        data = payload.get("offsets") or payload.get("data") or {}
        per_topic = data.get(topic) or {}
    return {int(partition): int(offset) for partition, offset in per_topic.items()}


def latest_checkpoint(
    stream: Stream, *, s3: Any | None = None, bucket: str | None = None
) -> tuple[datetime | None, dict[int, int]]:
    """The newest checkpoint offsets file's last-modified time and partition offsets."""
    client = s3 or _s3_client()
    bucket = bucket or os.environ.get("BUCKET_PLATFORM", "platform")
    prefix = f"checkpoints/{stream.query_name}/offsets/"
    response = client.list_objects_v2(Bucket=bucket, Prefix=prefix)
    objects = [item for item in response.get("Contents", []) if not item["Key"].endswith("/")]
    if not objects:
        return None, {}

    def order(item: dict[str, Any]) -> tuple[int, str]:
        suffix = item["Key"].rsplit("/", 1)[-1]
        return (int(suffix) if suffix.isdigit() else -1, item["Key"])

    newest = max(objects, key=order)
    body = client.get_object(Bucket=bucket, Key=newest["Key"])["Body"].read()
    return newest["LastModified"].astimezone(UTC), _parse_offsets(body, stream.topic)


def kafka_latest_offsets(topic: str, *, runner: Callable[[list[str]], str] | None = None) -> dict[int, int]:
    """Latest offsets of a topic via the Kafka CLI in the broker container."""
    command = [
        "docker",
        "compose",
        "-p",
        compose_project(),
        "exec",
        "-T",
        "kafka",
        "/opt/kafka/bin/kafka-get-offsets.sh",
        "--bootstrap-server",
        "kafka:9092",
        "--topic",
        topic,
    ]
    if runner is not None:
        output = runner(command)
    else:
        result = subprocess.run(command, cwd="/opt/edl", capture_output=True, text=True, check=True, timeout=30)
        output = result.stdout
    offsets: dict[int, int] = {}
    for line in output.splitlines():
        match = re.match(r"^.+?:(\d+):(\d+)$", line.strip())
        if match:
            offsets[int(match.group(1))] = int(match.group(2))
    return offsets


def lag_of(checkpoint: dict[int, int], latest: dict[int, int]) -> int:
    return sum(max(0, latest[p] - checkpoint.get(p, 0)) for p in latest)


def check_stream(
    stream: Stream,
    *,
    now: datetime | None = None,
    stale_seconds: int | None = None,
    max_lag: int | None = None,
    connect: Callable[[], dict[str, Any]] | None = None,
    checkpoint: Callable[[], tuple[datetime | None, dict[int, int]]] | None = None,
    latest_offsets: Callable[[], dict[int, int]] | None = None,
    service_running: Callable[[], bool] | None = None,
) -> dict[str, Any]:
    """Check one stream; returns a JSON-ready report with ``healthy`` and ``reasons``."""
    current = now or datetime.now(UTC)
    stale = (
        stale_seconds
        if stale_seconds is not None
        else int(os.environ.get("STREAM_STALE_SECONDS", DEFAULT_STALE_SECONDS))
    )
    limit_lag = max_lag if max_lag is not None else int(os.environ.get("STREAM_MAX_LAG", DEFAULT_MAX_LAG))
    reasons: list[str] = []

    if service_running is not None and not service_running():
        reasons.append(f"stream container {stream.service} is not running")

    try:
        connector = (connect or (lambda: connector_state(stream.connector)))()
    except Exception as exc:  # noqa: BLE001 - any connection error is an unhealthy connector
        connector = {"connector": "UNREACHABLE", "tasks": [], "running": False, "error": str(exc)}
    if not connector.get("running"):
        reasons.append(f"connector {stream.connector} is not RUNNING")

    progress_at: datetime | None = None
    checkpoint_offsets: dict[int, int] = {}
    try:
        progress_at, checkpoint_offsets = (checkpoint or (lambda: latest_checkpoint(stream)))()
    except Exception as exc:  # noqa: BLE001
        reasons.append(f"checkpoint read failed: {exc}")
    progress_age = None if progress_at is None else (current - progress_at).total_seconds()
    if progress_at is None:
        reasons.append("no streaming checkpoint found")

    lag: int | None = None
    try:
        offsets = (latest_offsets or (lambda: kafka_latest_offsets(stream.topic)))()
        if offsets:
            lag = lag_of(checkpoint_offsets, offsets)
            # Spark only writes a checkpoint when it consumes new messages. An idle
            # stream with lag 0 is healthy even if its last checkpoint is old; a
            # stream is stalled only when it has messages waiting and no progress.
            if lag > 0 and progress_at is not None and progress_age is not None and progress_age > stale:
                reasons.append(f"no progress for {progress_age:.0f}s (> {stale}s) with lag {lag}")
            if lag > limit_lag:
                reasons.append(f"consumer lag {lag} > {limit_lag}")
        elif progress_at is not None and progress_age is not None and progress_age > stale:
            reasons.append(f"no progress for {progress_age:.0f}s (> {stale}s)")
        else:
            reasons.append("no Kafka offsets returned")
    except Exception as exc:  # noqa: BLE001
        reasons.append(f"kafka offset read failed: {exc}")

    return {
        "stream": stream.name,
        "query": stream.query_name,
        "connector": connector,
        "last_progress_at": progress_at.isoformat() if progress_at else None,
        "progress_age_s": round(progress_age, 1) if progress_age is not None else None,
        "lag": lag,
        "healthy": not reasons,
        "reasons": reasons,
    }


def stream_container_running(service: str) -> bool:
    """Whether the compose container for a stream service is running."""
    profiles = ["--profile", "streaming", "--profile", "streaming-jobs"]
    listed = subprocess.run(
        ["docker", "compose", "-p", compose_project(), *profiles, "ps", "--status", "running", "-q", service],
        cwd="/opt/edl",
        capture_output=True,
        text=True,
        timeout=30,
    )
    return listed.returncode == 0 and bool(listed.stdout.strip())


def _restart_compose(service: str) -> None:
    """Restart the existing stream container; never create it from inside Airflow.

    `docker compose up` inside the Airflow container would resolve the compose bind
    mounts against the container's filesystem instead of the host's. `docker restart`
    only acts on the container the host compose project already created.
    """
    profiles = ["--profile", "streaming", "--profile", "streaming-jobs"]
    listed = subprocess.run(
        ["docker", "compose", "-p", compose_project(), *profiles, "ps", "-a", "-q", service],
        cwd="/opt/edl",
        capture_output=True,
        text=True,
        check=True,
        timeout=30,
    )
    ids = [line.strip() for line in listed.stdout.splitlines() if line.strip()]
    if not ids:
        raise RuntimeError(f"no existing container for stream service {service!r}")
    subprocess.run(["docker", "restart", *ids], check=True, timeout=120, capture_output=True)


def _restart_connector(connector: str, *, base_url: str | None = None) -> None:
    url = (base_url or _connect_url()).rstrip("/")
    with httpx.Client(timeout=15) as client:
        response = client.post(f"{url}/connectors/{connector}/restart?includeTasks=true&onlyFailed=false")
        response.raise_for_status()


def restart_stream(
    stream: Stream,
    *,
    restart_service: Callable[[str], None] | None = None,
    restart_connector: Callable[[str], None] | None = None,
) -> None:
    (restart_service or _restart_compose)(stream.service)
    (restart_connector or _restart_connector)(stream.connector)


def run_healthcheck(
    *,
    restart: bool = True,
    streams: tuple[Stream, ...] = STREAMS,
    sleep: Callable[[float], None] = time.sleep,
    monotonic: Callable[[], float] = time.monotonic,
) -> list[dict[str, Any]]:
    """Check both streams; optionally restart unhealthy ones once; returns the latest reports."""

    def check() -> list[dict[str, Any]]:
        return [check_stream(s, service_running=partial(stream_container_running, s.service)) for s in streams]

    reports = check()
    unhealthy = [report for report in reports if not report["healthy"]]
    if unhealthy and restart:
        by_name = {stream.name: stream for stream in streams}
        for report in unhealthy:
            restart_stream(by_name[report["stream"]])
        deadline = monotonic() + RECOVERY_SECONDS
        reports = check()
        while not all(report["healthy"] for report in reports) and monotonic() < deadline:
            sleep(RECOVERY_POLL_SECONDS)
            reports = check()
    return reports


def healthcheck_task() -> dict[str, Any]:
    """Airflow callable: fail the task when a stream is still unhealthy after a restart."""
    reports = run_healthcheck(restart=True)
    unhealthy = [report for report in reports if not report["healthy"]]
    if unhealthy:
        raise RuntimeError(
            "streaming health check failed: "
            + "; ".join(f"{r['stream']}: {', '.join(r['reasons'])}" for r in unhealthy)
        )
    return {"status": "OK", "streams": reports}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="orchestration.healthcheck", description=__doc__)
    parser.add_argument("--no-restart", action="store_true", help="report only, do not restart unhealthy streams")
    args = parser.parse_args(argv)
    try:
        reports = run_healthcheck(restart=not args.no_restart)
    except Exception as exc:  # noqa: BLE001
        print(json.dumps({"status": "FAILED", "error": f"{type(exc).__name__}: {exc}"}), file=sys.stderr)
        return 1
    print(
        json.dumps(
            {"status": "OK" if all(r["healthy"] for r in reports) else "UNHEALTHY", "streams": reports},
            separators=(",", ":"),
        )
    )
    return 0 if all(r["healthy"] for r in reports) else 1


if __name__ == "__main__":
    sys.exit(main())
