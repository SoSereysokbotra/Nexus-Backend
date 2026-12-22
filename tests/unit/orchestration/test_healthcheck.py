"""Unit tests for the streaming health check (spec §9.1, F4)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest

from orchestration import healthcheck as hc


def _stream() -> hc.Stream:
    return hc.STREAMS[0]


def test_parse_offsets_reads_spark_v1_file():
    topic = "nexus.payment_db.public.payments"
    body = (
        b"v1\n"
        + json.dumps({"batchWatermarkMs": 0, "batchTimestampMs": 1}).encode()
        + b"\n"
        + json.dumps({topic: {"0": 10, "1": 20, "2": 30}}).encode()
    )
    assert hc._parse_offsets(body, topic) == {0: 10, 1: 20, 2: 30}
    assert hc._parse_offsets(body, "another.topic") == {}
    wrapped = b"v1\n{bad\n" + json.dumps({"offsets": {topic: {"0": 7}}}).encode()
    assert hc._parse_offsets(wrapped, topic) == {0: 7}


def test_idle_stream_with_zero_lag_is_healthy_though_checkpoint_is_old():
    now = datetime(2026, 12, 16, 6, 0, tzinfo=UTC)
    offsets = {0: 15, 1: 17, 2: 3}
    report = hc.check_stream(
        _stream(),
        now=now,
        stale_seconds=300,
        connect=lambda: {"connector": "RUNNING", "tasks": ["RUNNING"], "running": True},
        checkpoint=lambda: (now - timedelta(hours=3), offsets),
        latest_offsets=lambda: offsets,
    )
    assert report["healthy"] is True
    assert report["lag"] == 0
    assert report["reasons"] == []


def test_lag_is_sum_of_non_negative_differences():
    assert hc.lag_of({0: 10, 1: 20}, {0: 12, 1: 20, 2: 5}) == 7
    assert hc.lag_of({0: 12}, {0: 10}) == 0


def test_healthcheck_healthy_when_connector_progress_and_lag_are_good():
    now = datetime(2026, 12, 16, 6, 0, tzinfo=UTC)
    report = hc.check_stream(
        _stream(),
        now=now,
        stale_seconds=300,
        connect=lambda: {"connector": "RUNNING", "tasks": ["RUNNING"], "running": True},
        checkpoint=lambda: (now - timedelta(seconds=30), {0: 100, 1: 50}),
        latest_offsets=lambda: {0: 105, 1: 55},
    )
    assert report["healthy"] is True
    assert report["lag"] == 10
    assert report["reasons"] == []


def test_healthcheck_reports_each_unhealthy_reason():
    now = datetime(2026, 12, 16, 6, 0, tzinfo=UTC)
    report = hc.check_stream(
        _stream(),
        now=now,
        stale_seconds=300,
        max_lag=100,
        connect=lambda: {"connector": "RUNNING", "tasks": ["FAILED"], "running": False},
        checkpoint=lambda: (now - timedelta(seconds=600), {0: 100}),
        latest_offsets=lambda: {0: 1000, 1: 0},
    )
    assert report["healthy"] is False
    text = " | ".join(report["reasons"])
    assert "connector payments-cdc is not RUNNING" in text
    assert "no progress for 600s (> 300s) with lag 900" in text
    assert "consumer lag 900 > 100" in text


def test_healthcheck_handles_missing_checkpoint_and_connector_error():
    report = hc.check_stream(
        _stream(),
        connect=lambda: (_ for _ in ()).throw(ConnectionError("connect down")),
        checkpoint=lambda: (None, {}),
        latest_offsets=lambda: {0: 5},
    )
    assert report["healthy"] is False
    assert report["connector"]["connector"] == "UNREACHABLE"
    assert "no streaming checkpoint found" in " ".join(report["reasons"])


def test_healthcheck_reports_stopped_stream_container():
    now = datetime(2026, 12, 16, 6, 0, tzinfo=UTC)
    report = hc.check_stream(
        _stream(),
        now=now,
        connect=lambda: {"connector": "RUNNING", "tasks": ["RUNNING"], "running": True},
        checkpoint=lambda: (now - timedelta(minutes=1), {0: 10}),
        latest_offsets=lambda: {0: 10},
        service_running=lambda: False,
    )
    assert report["healthy"] is False
    assert "stream container stream-payments-cdc is not running" in " ".join(report["reasons"])


def test_healthcheck_restarts_unhealthy_stream_then_rechecks(monkeypatch):
    unhealthy = {"stream": "payments", "healthy": False, "reasons": ["bad"]}
    healthy = {"stream": "payments", "healthy": True, "reasons": []}
    reports_iter = iter([unhealthy, healthy])
    restarted: list[str] = []
    monkeypatch.setattr(hc, "check_stream", lambda stream, **_: next(reports_iter))
    monkeypatch.setattr(hc, "restart_stream", lambda stream: restarted.append(stream.name))
    reports = hc.run_healthcheck(restart=True, streams=(hc.STREAMS[0],))
    assert restarted == [hc.STREAMS[0].name]
    assert reports[0]["healthy"] is True


def test_healthcheck_waits_for_a_restarted_stream_to_recover(monkeypatch):
    """The connector is not RUNNING in the first seconds after its restart; that is not a failure."""
    states = iter([False, False, False, True])
    restarted: list[str] = []
    slept: list[float] = []
    monkeypatch.setattr(hc, "check_stream", lambda s, **_: {"stream": s.name, "healthy": next(states), "reasons": []})
    monkeypatch.setattr(hc, "restart_stream", lambda stream: restarted.append(stream.name))
    reports = hc.run_healthcheck(streams=(hc.STREAMS[0],), sleep=slept.append, monotonic=lambda: 0.0)
    assert reports[0]["healthy"] is True
    assert restarted == ["payments"], "restarted once, not once per check"
    assert slept == [hc.RECOVERY_POLL_SECONDS] * 2


def test_healthcheck_gives_up_after_the_recovery_window(monkeypatch):
    clock = iter([0.0, 1.0, hc.RECOVERY_SECONDS + 1.0])
    monkeypatch.setattr(hc, "check_stream", lambda s, **_: {"stream": s.name, "healthy": False, "reasons": ["bad"]})
    monkeypatch.setattr(hc, "restart_stream", lambda stream: None)
    reports = hc.run_healthcheck(streams=(hc.STREAMS[0],), sleep=lambda _: None, monotonic=lambda: next(clock))
    assert reports[0]["healthy"] is False


def test_restart_compose_restarts_existing_container(monkeypatch):
    calls: list[list[str]] = []

    def fake_run(command, **kwargs):
        calls.append(command)

        class Result:
            stdout = "abc123\n"

        return Result()

    monkeypatch.setattr(hc.subprocess, "run", fake_run)
    monkeypatch.delenv("COMPOSE_PROJECT_NAME", raising=False)
    hc._restart_compose("stream-payments-cdc")
    assert calls[0][:8] == ["docker", "compose", "-p", "edl", "--profile", "streaming", "--profile", "streaming-jobs"]
    assert calls[0][-2:] == ["-q", "stream-payments-cdc"]
    assert calls[1] == ["docker", "restart", "abc123"]


def test_compose_commands_pass_the_chaos_project(monkeypatch):
    monkeypatch.setenv("COMPOSE_PROJECT_NAME", "edl-chaos")
    commands: list[list[str]] = []

    def fake_run(command, **kwargs):
        commands.append(command)

        class Result:
            stdout = "abc123\n"
            returncode = 0

        return Result()

    monkeypatch.setattr(hc.subprocess, "run", fake_run)
    hc.kafka_latest_offsets("topic")
    hc.stream_container_running("stream-payments-cdc")
    hc._restart_compose("stream-payments-cdc")
    compose = [command for command in commands if command[:2] == ["docker", "compose"]]
    assert len(compose) == 3
    assert all(command[:4] == ["docker", "compose", "-p", "edl-chaos"] for command in compose)


def test_restart_compose_fails_cleanly_without_container(monkeypatch):
    class Result:
        stdout = ""

    monkeypatch.setattr(hc.subprocess, "run", lambda *a, **k: Result())
    with pytest.raises(RuntimeError, match="no existing container"):
        hc._restart_compose("stream-payments-cdc")
