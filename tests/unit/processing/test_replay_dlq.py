"""Unit tests for the bounded DLQ replay command (F7, spec §5.2)."""

from __future__ import annotations

import json
from datetime import UTC, datetime

import pytest

from processing.streaming import replay_dlq

NOW = datetime(2026, 12, 22, 4, 0, tzinfo=UTC)


def _envelope(**overrides):
    after = {
        "payment_id": "990101",
        "policy_id": "1",
        "customer_id": "1",
        "amount": "25.00",
        "currency": "USD",
        "due_date": "2026-12-01",
        "payment_date": None,
        "method": "CARD",
        "status": "PENDING",
        "created_at": "2026-12-01T10:00:00Z",
        "updated_at": "2026-12-01T10:00:00Z",
    }
    after.update(overrides.pop("after", {}))
    envelope = {
        "before": None,
        "after": after,
        "op": "c",
        "ts_ms": 1796000000000,
        "source": {"lsn": 123456789, "txId": 1, "ts_ms": 1796000000000},
    }
    envelope.update(overrides)
    return envelope


def _record():
    raw = b'{"broken": ' + b'"x"}'
    return {
        "record_id": "stream=check-dlq/epoch=0/partition=1/offset=42",
        "dlq_name": "payments_cdc",
        "stream": "check-dlq",
        "epoch": "0",
        "partition": 1,
        "offset": 42,
        "topic": "nexus.payment_db.public.payments",
        "raw_key": "990101",
        "raw_bytes": raw,
        "raw_payload": raw.decode(),
        "error_reason": "invalid_contract_column_type",
        "_batch_id": "stream_payments_cdc:abc:7",
    }


def test_record_id_is_explicit_and_validated():
    ref = replay_dlq.parse_record_id("stream=abc-123/epoch=4/partition=2/offset=17")
    assert (ref["stream"], ref["epoch"], ref["partition"], ref["offset"]) == ("abc-123", "4", 2, 17)
    for bad in (
        "stream=abc",
        "stream=abc/epoch=0/partition=1/offset=-1",
        "stream=abc/epoch=x/partition=1/offset=1",
        "stream=../x/epoch=0/partition=1/offset=1",
        "stream=abc/epoch=0/partition=1/offset=1/extra=2",
    ):
        with pytest.raises(replay_dlq.ReplayError):
            replay_dlq.parse_record_id(bad)


def test_valid_payload_passes_the_stream_parse_rules():
    result = replay_dlq.validate_payments_payload(json.dumps(_envelope()))
    assert result == {"op": "c", "lsn": 123456789, "payment_id": 990101}

    deleted = _envelope(op="d", before={"payment_id": 990101, "amount": "25.00", "currency": "USD"})
    assert replay_dlq.validate_payments_payload(json.dumps(deleted))["op"] == "d"
    wrapped = {"payload": json.dumps(_envelope())}
    assert replay_dlq.validate_payments_payload(json.dumps(wrapped))["payment_id"] == 990101


def test_payload_wrapped_as_an_object_is_unwrapped_like_the_stream():
    # Connect with schemas on sends {"schema": ..., "payload": {...}}; the stream's
    # get_json_object(raw, "$.payload") unwraps the object, so the pre-check must too.
    wrapped = {"schema": {"type": "struct"}, "payload": _envelope()}
    assert replay_dlq.validate_payments_payload(json.dumps(wrapped))["payment_id"] == 990101
    # A null "payload" leaves the whole message, as coalesce() does in the stream.
    assert replay_dlq.validate_payments_payload(json.dumps(_envelope(payload=None)))["op"] == "c"
    with pytest.raises(replay_dlq.ReplayError, match="invalid_json_envelope"):
        replay_dlq.validate_payments_payload(json.dumps({"payload": [1, 2]}))


@pytest.mark.parametrize(
    ("payload", "reason"),
    [
        ("not json", "invalid_json_envelope"),
        ("[1, 2]", "invalid_json_envelope"),
        (json.dumps(_envelope(op="x")), "invalid_or_missing_op"),
        (json.dumps(_envelope(source={})), "missing_source_lsn"),
        (json.dumps(_envelope(after={"payment_id": "abc"})), "missing_or_invalid_payment_id"),
        (json.dumps(_envelope(after={"amount": "ten"})), "invalid_contract_column_type"),
        (json.dumps(_envelope(after={"due_date": "not-a-date"})), "invalid_contract_column_type"),
        (json.dumps(_envelope(after={"payment_date": "never"})), "invalid_contract_column_type"),
        (json.dumps(_envelope(after={"created_at": None})), "invalid_contract_column_type"),
    ],
)
def test_bad_payloads_are_refused_with_the_dlq_reason(payload, reason):
    with pytest.raises(replay_dlq.ReplayError, match=reason):
        replay_dlq.validate_payments_payload(payload)


def test_headers_keep_the_original_provenance():
    headers = dict(replay_dlq.build_replay_headers(_record(), "{}", replayed_at=NOW))
    assert headers["edl.replay.record_id"] == b"stream=check-dlq/epoch=0/partition=1/offset=42"
    assert headers["edl.replay.source_topic"] == b"nexus.payment_db.public.payments"
    assert headers["edl.replay.source_partition"] == b"1"
    assert headers["edl.replay.source_offset"] == b"42"
    assert headers["edl.replay.source_error_reason"] == b"invalid_contract_column_type"
    assert headers["edl.replay.source_batch_id"] == b"stream_payments_cdc:abc:7"
    assert headers["edl.replay.attempt"] == b"1"
    assert len(headers["edl.replay.original_sha256"]) == 64
    assert len(headers["edl.replay.corrected_sha256"]) == 64


def test_only_one_replay_attempt_is_allowed():
    record_id = "stream=check-dlq/epoch=0/partition=1/offset=42"
    replay_dlq.ensure_replay_allowed([], record_id)
    assert replay_dlq.ledger_contains(["other", record_id], record_id) is True
    with pytest.raises(replay_dlq.ReplayError, match="already replayed"):
        replay_dlq.ensure_replay_allowed([record_id], record_id)


def test_ledger_row_is_written_before_the_send():
    calls: list[str] = []
    replay_dlq.record_then_send(
        record_id="stream=a/epoch=0/partition=0/offset=0",
        append_ledger=lambda: calls.append("ledger"),
        send=lambda: calls.append("send"),
    )
    assert calls == ["ledger", "send"]


def test_a_failed_send_leaves_the_record_blocked():
    calls: list[str] = []

    def failing_send() -> None:
        calls.append("send")
        raise ConnectionError("broker down")

    with pytest.raises(replay_dlq.ReplayError, match="blocked") as raised:
        replay_dlq.record_then_send(
            record_id="stream=a/epoch=0/partition=0/offset=0",
            append_ledger=lambda: calls.append("ledger"),
            send=failing_send,
        )
    assert calls == ["ledger", "send"]
    assert "broker down" in str(raised.value)

    def failing_ledger() -> None:
        raise OSError("storage down")

    sent: list[str] = []
    with pytest.raises(OSError):
        replay_dlq.record_then_send(
            record_id="stream=a/epoch=0/partition=0/offset=0",
            append_ledger=failing_ledger,
            send=lambda: sent.append("send"),
        )
    assert sent == [], "nothing may be sent without a ledger row"


def test_ledger_row_records_the_attempt_and_path(monkeypatch):
    monkeypatch.setenv("BUCKET_BRONZE", "brz-bkt")
    assert replay_dlq.replay_ledger_path("payments_cdc") == "s3a://brz-bkt/_dlq_replays/payments_cdc"
    corrected = json.dumps(_envelope())
    headers = replay_dlq.build_replay_headers(_record(), corrected, replayed_at=NOW)
    row = replay_dlq.build_ledger_row(
        record=_record(), corrected_payload=corrected, headers=headers, replayed_at=NOW.replace(tzinfo=None)
    )
    assert row["record_id"] == "stream=check-dlq/epoch=0/partition=1/offset=42"
    assert row["original_topic"] == "nexus.payment_db.public.payments"
    assert row["original_error_reason"] == "invalid_contract_column_type"
    assert len(row["original_payload_sha256"]) == 64 and len(row["corrected_payload_sha256"]) == 64
    assert "edl.replay.source_offset" in row["headers_json"]


def test_unsupported_dlq_and_claim_payload_are_refused_before_spark():
    with pytest.raises(replay_dlq.ReplayError, match="unsupported DLQ"):
        replay_dlq.replay(
            dlq_name="policy_events",
            record_id="stream=a/epoch=0/partition=0/offset=0",
            corrected_payload="{}",
            bootstrap_servers="kafka:9092",
            spark=object(),
        )
    with pytest.raises(replay_dlq.ReplayError, match="invalid_json_envelope"):
        replay_dlq.replay(
            dlq_name="payments_cdc",
            record_id="stream=a/epoch=0/partition=0/offset=0",
            corrected_payload="bad",
            bootstrap_servers="kafka:9092",
            spark=object(),
        )
