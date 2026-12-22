"""Pushgateway metrics: text format, grouping path, and quiet skip when monitoring is off."""

from __future__ import annotations

from typing import Any

import httpx
import pytest

from ingestion import metrics


@pytest.fixture(autouse=True)
def _reset_push_backoff():
    metrics.reset_backoff()
    yield
    metrics.reset_backoff()


def test_text_format_escapes_labels_and_writes_one_type_line_per_name():
    text = metrics.format_samples(
        [
            metrics.Sample("edl_ingest_records_last_run", 5, {"source": "crm", "note": 'a"b\\c'}),
            metrics.Sample("edl_ingest_records_last_run", 7, {"source": "policy"}),
            metrics.Sample("edl_stream_event_latency_seconds", 0.5, {"quantile": "0.5"}, "summary"),
            metrics.Sample("edl_stream_event_latency_seconds_count", 3, {}, None),
        ]
    )
    assert text == (
        "# TYPE edl_ingest_records_last_run gauge\n"
        'edl_ingest_records_last_run{source="crm",note="a\\"b\\\\c"} 5\n'
        'edl_ingest_records_last_run{source="policy"} 7\n'
        "# TYPE edl_stream_event_latency_seconds summary\n"
        'edl_stream_event_latency_seconds{quantile="0.5"} 0.5\n'
        "edl_stream_event_latency_seconds_count 3\n"
    )


def test_push_is_skipped_when_no_url_is_configured(monkeypatch):
    monkeypatch.delenv(metrics.PUSHGATEWAY_URL_ENV, raising=False)
    called: list[Any] = []
    monkeypatch.setattr(httpx, "put", lambda *a, **k: called.append((a, k)))
    assert metrics.push("edl_test", [metrics.Sample("edl_x", 1)]) is False
    assert called == []


def test_push_sends_one_group_with_labels_in_the_url(monkeypatch):
    monkeypatch.setenv(metrics.PUSHGATEWAY_URL_ENV, "http://pushgateway:9091")
    seen: list[tuple[str, dict[str, str], str]] = []

    def fake_put(url, *, content, headers, timeout):
        seen.append((url, headers, content.decode()))
        return httpx.Response(200, request=httpx.Request("PUT", url))

    monkeypatch.setattr(httpx, "put", fake_put)
    assert metrics.push(
        "edl_extract",
        [metrics.Sample("edl_ingest_records_last_run", 5)],
        grouping={"source": "crm", "entity": "customers"},
    )
    assert seen[0][0] == "http://pushgateway:9091/metrics/job/edl_extract/source/crm/entity/customers"
    assert "edl_ingest_records_last_run 5" in seen[0][2]


def test_a_failed_push_is_ignored(monkeypatch):
    monkeypatch.setenv(metrics.PUSHGATEWAY_URL_ENV, "http://pushgateway:9091")

    def boom(*args, **kwargs):
        raise httpx.ConnectError("pushgateway is off")

    monkeypatch.setattr(httpx, "put", boom)
    assert metrics.push("edl_test", [metrics.Sample("edl_x", 1)]) is False


def test_push_uses_a_two_second_timeout(monkeypatch):
    monkeypatch.setenv(metrics.PUSHGATEWAY_URL_ENV, "http://pushgateway:9091")
    seen: list[float] = []

    def fake_put(url, *, content, headers, timeout):
        seen.append(timeout)
        return httpx.Response(200, request=httpx.Request("PUT", url))

    monkeypatch.setattr(httpx, "put", fake_put)
    assert metrics.push("edl_test", [metrics.Sample("edl_x", 1)]) is True
    assert seen == [2.0]


def test_a_failed_push_skips_later_pushes_and_logs_once(monkeypatch, caplog):
    monkeypatch.setenv(metrics.PUSHGATEWAY_URL_ENV, "http://pushgateway:9091")
    calls: list[str] = []
    now = [1000.0]

    def boom(url, *, content, headers, timeout):
        calls.append(url)
        raise httpx.ConnectError("pushgateway is off")

    monkeypatch.setattr(httpx, "put", boom)
    monkeypatch.setattr(metrics.time, "monotonic", lambda: now[0])
    sample = [metrics.Sample("edl_x", 1)]
    with caplog.at_level("WARNING"):
        assert metrics.push("edl_test", sample) is False
        now[0] += 60
        assert metrics.push("edl_test", sample) is False
    assert len(calls) == 1
    assert len([r for r in caplog.records if r.levelname == "WARNING"]) == 1
    # After the skip window a push is tried again.
    now[0] += metrics.FAILURE_SKIP_S + 1
    assert metrics.push("edl_test", sample) is False
    assert len(calls) == 2


def test_record_dq_labels_each_rule_with_its_severity(monkeypatch):
    pushes: list[tuple[str, list[metrics.Sample], dict[str, str] | None]] = []

    def fake_push(job, samples, *, grouping=None, base_url=None):
        pushes.append((job, list(samples), dict(grouping or {})))
        return True

    monkeypatch.setattr(metrics, "push", fake_push)
    metrics.record_dq(
        entity="customers",
        counts=[("CUS-001", 9, 1), ("CUS-004", 8, 2), ("UNLISTED", 3, 0)],
        quarantine_open=4,
        severities={"CUS-001": "error", "CUS-004": "warn"},
    )
    assert len(pushes) == 1
    job, samples, grouping = pushes[0]
    assert (job, grouping) == (metrics.DQ_JOB, {"entity": "customers"})
    labelled = [
        (s.labels["rule_id"], s.labels["outcome"], s.labels["severity"])
        for s in samples
        if s.name == "edl_dq_records_last_run"
    ]
    assert labelled == [
        ("CUS-001", "passed", "error"),
        ("CUS-001", "failed", "error"),
        ("CUS-004", "passed", "warn"),
        ("CUS-004", "failed", "warn"),
        ("UNLISTED", "passed", "warn"),
        ("UNLISTED", "failed", "warn"),
    ]
    assert any(s.name == "edl_quarantine_open" and s.value == 4 for s in samples)


def test_an_idle_stream_reports_progress_and_zero_lag_only(monkeypatch):
    pushes: list[tuple[str, list[metrics.Sample], dict[str, str] | None]] = []

    def fake_push(job, samples, *, grouping=None, base_url=None):
        pushes.append((job, list(samples), dict(grouping or {})))
        return True

    monkeypatch.setattr(metrics, "push", fake_push)
    metrics.record_stream_idle("stream_payments_cdc", idle_ts=1797900000.5)
    # One push, to the progress group only: the pipeline group keeps its last batch duration.
    assert [(job, grouping) for job, _, grouping in pushes] == [
        (metrics.STREAM_PROGRESS_JOB, {"stream": "stream_payments_cdc"})
    ]
    assert [(s.name, s.value) for s in pushes[0][1]] == [
        ("edl_stream_last_progress_timestamp", 1797900000.5),
        ("edl_stream_lag_events", 0),
    ]


def test_schema_drift_counts_are_pushed_per_entity_zeros_included(monkeypatch):
    pushes: list[tuple[str, list[metrics.Sample], dict[str, str] | None]] = []

    def fake_push(job, samples, *, grouping=None, base_url=None):
        pushes.append((job, list(samples), dict(grouping or {})))
        return True

    monkeypatch.setattr(metrics, "push", fake_push)
    metrics.record_schema_drift(
        source="policy", entity="policies", counts={"added": 1, "compatible": 0, "removed": 0, "changed": 0}
    )
    ((job, samples, grouping),) = pushes
    assert (job, grouping) == (metrics.SCHEMA_DRIFT_JOB, {"source": "policy", "entity": "policies"})
    assert [(s.name, s.labels, s.value) for s in samples] == [
        ("edl_schema_drift_columns", {"change": "added"}, 1),
        ("edl_schema_drift_columns", {"change": "changed"}, 0),
        ("edl_schema_drift_columns", {"change": "compatible"}, 0),
        ("edl_schema_drift_columns", {"change": "removed"}, 0),
    ]


def test_a_successful_push_clears_the_failure_skip(monkeypatch):
    monkeypatch.setenv(metrics.PUSHGATEWAY_URL_ENV, "http://pushgateway:9091")
    now = [1000.0]
    fail = [True]

    def fake_put(url, *, content, headers, timeout):
        if fail[0]:
            raise httpx.ConnectError("pushgateway is off")
        return httpx.Response(200, request=httpx.Request("PUT", url))

    monkeypatch.setattr(httpx, "put", fake_put)
    monkeypatch.setattr(metrics.time, "monotonic", lambda: now[0])
    sample = [metrics.Sample("edl_x", 1)]
    assert metrics.push("edl_test", sample) is False
    now[0] += metrics.FAILURE_SKIP_S + 1
    fail[0] = False
    assert metrics.push("edl_test", sample) is True
    assert metrics.push("edl_test", sample) is True
