"""Group 2a: F2 Kafka down, F6 duplicate events, F7 malformed event and DLQ replay, F4 stream crash.

Spec §10.2. Runs only in the disposable edl-chaos project, marked `chaos`, one failure at a time,
in this order (pytest keeps the file order): F2, F6, F7, F4. The stack is the payments stream
alone (tests/chaos/conftest.py): payment-db, Debezium, Kafka, the stream job, the lake and
monitoring. Silver is compared with the source after every recovery.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest
import stream_support as ss
from chaos_support import (
    GROUP2A_PROFILES,
    alert_evidence_text,
    check_memory,
    compose,
    find_firing_alert,
    prometheus_query,
    service_running,
    wait_for_firing_alert,
    wait_until,
)

pytestmark = pytest.mark.chaos
CHAOS_GROUP = "group2a"
P = GROUP2A_PROFILES
STREAM_SERVICE = "stream-payments-cdc"
MIN_KAFKA_OUTAGE_S = 150
AUTO_RECOVERY_S = 600
OUTAGE_WORDS = (
    "broker may not be available",
    "connection to node",
    "disconnected",
    "timeoutexception",
    "unknownhost",
    "unable to resolve",
    "failed to update metadata",
)


def _assert_source_equals_silver(env: dict[str, str], state: dict[str, Any]) -> dict[str, Any]:
    result = ss.compare_source_and_silver(env, state)
    assert result["missing_in_silver"] == [], result
    assert result["extra_in_silver"] == [], result
    assert result["differing"] == [], result
    assert result["source_count"] == result["silver_count"], result
    assert result["source_checksum"] == result["silver_checksum"], result
    return result


def _firing(env: dict[str, str], *names: str) -> dict[str, bool]:
    return {name: find_firing_alert(env, name, {"stream": ss.QUERY_NAME}) is not None for name in names}


def _progress_age(env: dict[str, str]) -> float | None:
    result = prometheus_query(env, f'time() - edl_stream_last_progress_timestamp{{stream="{ss.QUERY_NAME}"}}')
    return float(result[0]["value"][1]) if result else None


def _envelope(payment_id: int, lsn: int, *, amount: str) -> dict[str, Any]:
    row = {
        "payment_id": payment_id,
        "policy_id": 1,
        "customer_id": 1,
        "amount": amount,
        "currency": "USD",
        "due_date": 20819,  # Debezium: days since 1970-01-01 (2027-01-01)
        "payment_date": None,
        "method": "CARD",
        "status": "PENDING",
        "created_at": "2026-12-22T00:00:00Z",
        "updated_at": "2026-12-22T00:00:00Z",
    }
    return {"before": None, "after": row, "op": "c", "ts_ms": 1797900000000, "source": {"lsn": lsn, "txId": 1}}


def _compact(value: dict[str, Any]) -> str:
    return json.dumps(value, separators=(",", ":"))


# ---------------------------------------------------------------------------------------- F2


def test_f2_kafka_broker_down(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    ss.wait_caught_up(env)
    offsets_before = ss.end_offsets(env)
    slot_before = ss.replication_slot(env)
    started = datetime.now(UTC)
    observed: dict[str, Any] = {}

    try:
        compose("stop", "kafka", profiles=P, env=env, timeout=120)
        wait_until(lambda: not service_running("kafka"), timeout=60, message="kafka did not stop")

        # Changes made while the broker is down: 10 inserts and 3 updates.
        ids = ss.insert_payments(env, 10, tag="f2")
        ss.complete_payments(env, ids[:3])

        def outage_visible() -> bool:
            connect_logs = ss.container_logs("kafka-connect", since=started).lower()
            stream_logs = ss.container_logs(STREAM_SERVICE, since=started).lower()
            exporter = prometheus_query(env, 'up{job="kafka-exporter"}')
            observed.update(
                connector=ss.connector_states(env),
                connect_log_errors=sorted(word for word in OUTAGE_WORDS if word in connect_logs),
                stream_log_errors=sorted(word for word in OUTAGE_WORDS if word in stream_logs),
                kafka_exporter_up=[float(sample["value"][1]) for sample in exporter],
            )
            return bool(observed["connect_log_errors"]) and (
                bool(observed["stream_log_errors"]) or observed["kafka_exporter_up"] == [0.0]
            )

        wait_until(outage_visible, timeout=300, interval=10, message=f"the Kafka outage was not visible: {observed}")
        # A real outage, not a blip: long enough for the stream query and kafka-exporter to see it.
        wait_until(
            lambda: (datetime.now(UTC) - started).total_seconds() >= MIN_KAFKA_OUTAGE_S,
            timeout=MIN_KAFKA_OUTAGE_S + 30,
            interval=10,
        )
        outage_visible()

        # Spec F2: Debezium pauses and the replication slot keeps the WAL of the new changes.
        slot_down = ss.replication_slot(env)
        observed["slot_before"] = slot_before
        observed["slot_while_down"] = slot_down
        assert slot_down["retained_bytes"] > 0, "the slot should hold the WAL of the changes made while Kafka was down"
        observed["alerts_while_down"] = _firing(env, "StreamingStalled", "ConsumerLagHigh")
        down_for = (datetime.now(UTC) - started).total_seconds()
    finally:
        compose("start", "kafka", profiles=P, env=env, timeout=180)
        wait_until(lambda: ss.end_offsets(env), timeout=180, interval=5, message="kafka did not come back")

    # Recovery: the connector resumes from its stored offsets by itself. After a broker outage the
    # Connect worker rejoins its group, then holds the lost connector UNASSIGNED for up to
    # scheduled.rebalance.max.delay.ms (5 min by default) before it takes it back; a restart call
    # cannot run before that. So wait up to 10 min; restart (the runbook step) only after that.
    kafka_back = datetime.now(UTC)
    states_seen: list[str] = []

    def resumed() -> bool:
        state = ss.connector_states(env)
        if not states_seen or states_seen[-1] != state:
            states_seen.append(state)
        return ss.connector_running(env) and ss.published_since(env, offsets_before) >= 13

    restart_reason: str | None = None
    try:
        wait_until(resumed, timeout=AUTO_RECOVERY_S, interval=10, message="connector did not resume")
    except AssertionError:
        restart_reason = f"not resumed {AUTO_RECOVERY_S} s after Kafka returned ({ss.connector_states(env)})"
    recovered_after = (datetime.now(UTC) - kafka_back).total_seconds()
    observed["connector_states_after_kafka_returned"] = states_seen
    if restart_reason is not None:
        observed["connect_errors_after_kafka_returned"] = [
            line.strip()[:300]
            for line in ss.container_logs("kafka-connect", since=kafka_back).splitlines()
            if " ERROR " in line or "Exception" in line
        ][-8:]
        ss.restart_connector(env)
        wait_until(lambda: ss.connector_running(env), timeout=180, interval=5, message="connector not RUNNING")
        ss.wait_published(env, offsets_before, 13, timeout=300)
    recovered_without_restart = restart_reason is None

    def wal_flushed() -> bool:
        return ss.replication_slot(env)["retained_bytes"] < 1_000_000 and ss.caught_up(env)

    wait_until(wal_flushed, timeout=600, interval=10, message="the connector or the stream did not catch up")
    batch, committed = ss.wait_caught_up(env, timeout=600)
    offsets_after = ss.end_offsets(env)
    delta = sum(offsets_after.values()) - sum(offsets_before.values())
    assert delta >= 13, f"expected at least 13 new events (10 inserts, 3 updates), got {delta}"

    state = ss.stream_state(env, P)
    comparison = _assert_source_equals_silver(env, state)
    memory = check_memory("F2 after recovery")
    evidence = {
        "scenario": "F2 Kafka broker down",
        "started_at": started.isoformat(timespec="seconds"),
        "kafka_down_seconds": round(down_for),
        "changes_while_down": {"inserted": len(ids), "updated": 3},
        "observed_while_down": observed,
        "connector_recovered_without_restart": recovered_without_restart,
        "connector_restart_reason": restart_reason,
        "connector_resumed_seconds_after_kafka_returned": round(recovered_after),
        "topic_offset_delta": delta,
        "committed_batch": batch,
        "committed_offsets": committed,
        "end_offsets": offsets_after,
        "slot_after": ss.replication_slot(env),
        "source_vs_silver": {k: comparison[k] for k in ("source_count", "silver_count", "source_checksum")},
        "alerts_after": _firing(env, "StreamingStalled", "ConsumerLagHigh"),
        "edl_chaos_memory_gib": round(memory / 1024**3, 2),
    }
    ss.write_evidence("f2-kafka-down.json", json.dumps(evidence, indent=2, default=str) + "\n")
    print(f"\n[F2] {json.dumps(evidence, default=str)}")


# ---------------------------------------------------------------------------------------- F6


def test_f6_duplicate_cdc_event(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    ss.wait_caught_up(env)
    state_before = ss.stream_state(env, P)
    _assert_source_equals_silver(env, state_before)
    silver_before = ss.silver_checksum(ss.silver_live_rows(state_before))
    bronze_before = state_before["bronze"]["count"]

    # A real Debezium event, delivered twice more (at-least-once delivery does exactly this).
    partition, offset = ss.last_record(env)
    key, value = ss.read_record(env, partition, offset)
    offsets_before = ss.end_offsets(env)
    ss.produce(env, [(key, value), (key, value)])
    offsets_after = ss.end_offsets(env)
    assert sum(offsets_after.values()) - sum(offsets_before.values()) == 2
    assert offsets_after[partition] - offsets_before[partition] == 2, "the same key must land in the same partition"

    batch, committed = ss.wait_caught_up(env)
    state = ss.stream_state(env, P)
    comparison = _assert_source_equals_silver(env, state)
    assert ss.silver_checksum(ss.silver_live_rows(state)) == silver_before, "a duplicate must not change Silver"
    assert state["bronze"]["count"] == bronze_before + 2, "Bronze keeps every delivery (append-only)"
    assert set(state["bronze"]["operations"]) == {"append"}
    assert state["dlq"][ss.DLQ_NAME] == state_before["dlq"][ss.DLQ_NAME], "a duplicate is not malformed"

    evidence = {
        "scenario": "F6 duplicate CDC event",
        "duplicated_record": {"partition": partition, "offset": offset, "key": key},
        "deliveries_added": 2,
        "committed_batch": batch,
        "committed_offsets": committed,
        "silver_checksum_before": silver_before,
        "silver_checksum_after": ss.silver_checksum(ss.silver_live_rows(state)),
        "bronze_rows_before": bronze_before,
        "bronze_rows_after": state["bronze"]["count"],
        "bronze_operations": sorted(set(state["bronze"]["operations"])),
        "source_vs_silver": {k: comparison[k] for k in ("source_count", "silver_count", "source_checksum")},
    }
    ss.write_evidence("f6-duplicate-event.json", json.dumps(evidence, indent=2, default=str) + "\n")
    print(f"\n[F6] {json.dumps(evidence, default=str)}")


# ---------------------------------------------------------------------------------------- F7


def test_f7_malformed_event_goes_to_the_dlq_and_is_replayed_once(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    ss.wait_caught_up(env)
    state_before = ss.stream_state(env, P)
    dlq_before = len(state_before["dlq"][ss.DLQ_NAME])
    started = datetime.now(UTC)

    # One poison event (amount "ten"), then a real change through the source database.
    payment_id = ss.SYNTHETIC_PAYMENT_ID_FLOOR + 1
    key = _compact({"payment_id": payment_id})
    poison = _envelope(payment_id, 7_000_001, amount="ten")
    published_before = ss.end_offsets(env)
    ss.produce(env, [(key, _compact(poison))])
    (valid_id,) = ss.insert_payments(env, 1, tag="f7")

    ss.wait_published(env, published_before, 2)
    ss.wait_caught_up(env)
    state = ss.stream_state(env, P)
    _assert_source_equals_silver(env, state)  # the stream went on: the real change is in Silver
    assert valid_id in {row["payment_id"] for row in ss.silver_live_rows(state)}
    entries = state["dlq"][ss.DLQ_NAME]
    assert len(entries) == dlq_before + 1, entries
    entry = next(e for e in entries if e["raw_payload"] == _compact(poison))
    assert entry["error_reason"] == "invalid_contract_column_type"
    assert entry["topic"] == ss.TOPIC
    assert ss.silver_live_rows(state, synthetic=True) == [], "a poison event must not reach Silver"
    batches = ss.micro_batches(STREAM_SERVICE, since=started)
    dlq_logged = sum(int(event.get("dlq", 0)) for event in batches)
    assert dlq_logged >= 1, f"the stream log shows no DLQ record: {batches}"

    # Replay once, corrected, through the replay command (it runs the stream's parser first).
    record_id = (
        f"stream={entry['stream']}/epoch={entry['epoch']}/partition={entry['partition']}/offset={entry['offset']}"
    )
    corrected = _compact(_envelope(payment_id, 7_000_001, amount="25.00"))
    offsets_before = ss.end_offsets(env)
    replay_args = ["--dlq-name", ss.DLQ_NAME, "--record-id", record_id, "--payload", corrected]
    replayed = ss.spark_one_shot(env, P, "/opt/edl/processing/streaming/replay_dlq.py", *replay_args)
    replay_row = ss.last_json_line(replayed.stdout)
    assert replay_row["status"] == "REPLAYED"
    assert sum(ss.end_offsets(env).values()) - sum(offsets_before.values()) == 1

    # A second attempt is refused by the ledger, and nothing is sent.
    offsets_before_second = ss.end_offsets(env)
    second = compose(
        *ss.SPARK_ONE_SHOT,
        "-e",
        "SPARK_STORAGE_ROLE=STREAMING",
        "spark",
        "/opt/edl/processing/streaming/replay_dlq.py",
        *replay_args,
        profiles=P,
        env=env,
        timeout=600,
        check=False,
    )
    assert second.returncode == 2, second.stdout[-1000:] + second.stderr[-1000:]
    assert "already replayed" in (second.stdout + second.stderr)
    assert ss.end_offsets(env) == offsets_before_second

    batch, committed = ss.wait_caught_up(env)
    after = ss.stream_state(env, P)
    comparison = _assert_source_equals_silver(env, after)
    synthetic = ss.silver_live_rows(after, synthetic=True)
    assert [(row["payment_id"], row["amount"]) for row in synthetic] == [(payment_id, "25.00")]
    assert after["bronze"]["synthetic_rows"] == {str(payment_id): 1}, "the replayed event lands in Bronze once"
    assert [row["record_id"] for row in after["replay_ledger"]] == [record_id]
    ledger = after["replay_ledger"][0]
    assert ledger["original_error_reason"] == "invalid_contract_column_type"
    assert ledger["original_topic"] == ss.TOPIC
    assert len(after["dlq"][ss.DLQ_NAME]) == dlq_before + 1, "the corrected event is not malformed"

    evidence = {
        "scenario": "F7 malformed CDC event, DLQ and one replay",
        "poison": {"payment_id": payment_id, "error_reason": entry["error_reason"], "record_id": record_id},
        "dlq_records_logged_by_the_stream": dlq_logged,
        "valid_change_after_the_poison": valid_id,
        "replay_headers": replay_row["headers"],
        "second_replay": "refused (exit 2, already replayed); no record sent",
        "ledger": ledger,
        "silver_row_after_replay": synthetic[0],
        "bronze_rows_for_the_payment": after["bronze"]["synthetic_rows"],
        "committed_batch": batch,
        "committed_offsets": committed,
        "source_vs_silver": {k: comparison[k] for k in ("source_count", "silver_count", "source_checksum")},
    }
    ss.write_evidence("f7-dlq-replay.json", json.dumps(evidence, indent=2, default=str) + "\n")
    print(f"\n[F7] {json.dumps(evidence, default=str)}")


# ---------------------------------------------------------------------------------------- F4


def test_f4_stream_job_crash(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    ss.wait_caught_up(env)
    alerts_before = _firing(env, "StreamingStalled")
    offsets_before = ss.end_offsets(env)
    batch_before, committed_before = ss.committed_offsets()

    stopped_at = datetime.now(UTC)
    try:
        compose("stop", STREAM_SERVICE, profiles=P, env=env, timeout=120)
        wait_until(lambda: not service_running(STREAM_SERVICE), timeout=60, message="the stream did not stop")
        ids = ss.insert_payments(env, 10, tag="f4")
        ss.complete_payments(env, ids[:3])
        # Kafka keeps the events; the checkpoint does not move.
        ss.wait_published(env, offsets_before, 13)
        assert ss.committed_offsets() == (batch_before, committed_before)
        alert = wait_for_firing_alert(env, "StreamingStalled", {"stream": ss.QUERY_NAME}, timeout=900)
        fired_after = (datetime.now(UTC) - stopped_at).total_seconds()
        ss.write_evidence(
            "streaming-stalled-alert.txt",
            alert_evidence_text(
                alert,
                context=(
                    f"F4: {STREAM_SERVICE} stopped at {stopped_at.isoformat(timespec='seconds')} in edl-chaos; "
                    f"13 changes waiting in Kafka; the alert fired {fired_after:.0f} s after the stop"
                ),
            ),
        )
    finally:
        compose("start", STREAM_SERVICE, profiles=P, env=env, timeout=120)

    batch, committed = ss.wait_caught_up(env, timeout=600)
    wait_until(
        lambda: find_firing_alert(env, "StreamingStalled", {"stream": ss.QUERY_NAME}) is None,
        timeout=300,
        interval=10,
        message="StreamingStalled did not clear after the restart",
    )
    state = ss.stream_state(env, P)
    comparison = _assert_source_equals_silver(env, state)
    assert batch is not None and batch_before is not None and batch > batch_before
    assert committed == ss.end_offsets(env)

    # After the catch-up the stream is idle and healthy. It must keep reporting progress, or
    # StreamingStalled fires on a quiet stream (Spark 3.5+ reports idle via onQueryIdle).
    idle_from = datetime.now(UTC)
    wait_until(lambda: (datetime.now(UTC) - idle_from).total_seconds() > 120, timeout=150, interval=10)
    idle_age = _progress_age(env)
    assert idle_age is not None and idle_age < 90, f"an idle stream stopped reporting progress ({idle_age} s old)"
    memory = check_memory("F4 after recovery")
    evidence = {
        "scenario": "F4 streaming job crash",
        "streaming_stalled_firing_before_the_stop": alerts_before["StreamingStalled"],
        "stopped_at": stopped_at.isoformat(timespec="seconds"),
        "alert_fired_seconds_after_stop": round(fired_after),
        "changes_while_stopped": {"inserted": len(ids), "updated": 3},
        "checkpoint_before": {"batch": batch_before, "offsets": committed_before},
        "checkpoint_after": {"batch": batch, "offsets": committed},
        "source_vs_silver": {k: comparison[k] for k in ("source_count", "silver_count", "source_checksum")},
        "progress_age_seconds_after_120s_idle": idle_age,
        "edl_chaos_memory_gib": round(memory / 1024**3, 2),
    }
    ss.write_evidence("f4-stream-crash.json", json.dumps(evidence, indent=2, default=str) + "\n")
    print(f"\n[F4] {json.dumps(evidence, default=str)}")
