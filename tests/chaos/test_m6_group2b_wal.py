"""Group 2b F3: a stopped Debezium consumer makes the replication slot hold WAL (spec §10.2, §12.2).

Runs only in the disposable edl-chaos project, marked `chaos`. The stack is the Group 2a payments
stream plus postgres-exporter-payment (tests/chaos/conftest.py). Kafka Connect is stopped, a few
real payment changes are made, and WAL is written through a disposable table until the slot
holds just over 1 GB. ``ReplicationSlotWALHigh`` must fire. Connect then starts again, the slot
must drain and Silver must equal the source. The slot is never dropped.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import cdc_support as cdc
import pytest
import stream_support as ss
from chaos_support import (
    GROUP2A_PROFILES,
    ChaosConfigError,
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
CHAOS_GROUP = "group2b_wal"
P = GROUP2A_PROFILES
SLOT = "debezium_payments_slot"
GiB = 1024**3
MiB = 1024**2
START_DISK_FLOOR = 3 * GiB  # refuse to start below this much free space on the data volume
DISK_FLOOR = 2 * GiB  # stop writing WAL below this
WAL_TARGET = 1_100_000_000  # just past the alert's 1e9 bytes
WAL_CAP = 1_500_000_000  # stop if the slot ever holds more than this
SWITCHES_PER_STEP = 8  # about 128 MiB of WAL per step
MAX_STEPS = 20
AUTO_RECOVERY_S = 600


def _exporter_wal(env: dict[str, str]) -> float | None:
    result = prometheus_query(env, f'pg_replication_slots_pg_wal_lsn_diff{{slot_name="{SLOT}"}}')
    return float(result[0]["value"][1]) if result else None


def _assert_source_equals_silver(env: dict[str, str], state: dict[str, Any]) -> dict[str, Any]:
    result = ss.compare_source_and_silver(env, state)
    assert result["missing_in_silver"] == [], result
    assert result["extra_in_silver"] == [], result
    assert result["differing"] == [], result
    assert result["source_count"] == result["silver_count"], result
    assert result["source_checksum"] == result["silver_checksum"], result
    return result


def test_f3_replication_slot_holds_wal(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    ss.wait_caught_up(env)

    # Safety first: Postgres must never invalidate the slot, and the volume needs room.
    keep_size = cdc.payment_setting(env, "max_slot_wal_keep_size")
    assert keep_size == "-1", f"max_slot_wal_keep_size is {keep_size}; the slot could be invalidated"
    disk_before = cdc.payment_db_disk(env)
    if disk_before["free_bytes"] < START_DISK_FLOOR:
        raise ChaosConfigError(f"payment-db volume has only {disk_before['free_bytes'] / GiB:.1f} GiB free")
    exporter_before = wait_until(
        lambda: _exporter_wal(env) is not None and [_exporter_wal(env)],
        timeout=180,
        interval=10,
        message="postgres-exporter-payment does not report the slot",
    )[0]
    slot_before = ss.replication_slot(env)
    offsets_before = ss.end_offsets(env)
    state_before = ss.stream_state(env, P)
    started = datetime.now(UTC)
    observed: dict[str, Any] = {
        "max_slot_wal_keep_size": keep_size,
        "disk_before": disk_before,
        "slot_before": slot_before,
        "exporter_wal_before": exporter_before,
    }
    steps: list[dict[str, Any]] = []

    try:
        compose("stop", "kafka-connect", profiles=P, env=env, timeout=180)
        wait_until(lambda: not service_running("kafka-connect"), timeout=60, message="kafka-connect did not stop")

        # Real business changes while the consumer is stopped: 10 inserts and 3 updates.
        ids = ss.insert_payments(env, 10, tag="f3")
        ss.complete_payments(env, ids[:3])

        # WAL through the disposable table, a bounded step at a time, with the disk checked each step.
        while True:
            slot = ss.replication_slot(env)
            disk = cdc.payment_db_disk(env)
            steps.append(
                {
                    "retained_from_restart_bytes": slot["retained_from_restart_bytes"],
                    "pg_wal_bytes": disk["pg_wal_bytes"],
                    "free_bytes": disk["free_bytes"],
                }
            )
            if disk["free_bytes"] < DISK_FLOOR:
                raise ChaosConfigError(f"stopped: only {disk['free_bytes'] / GiB:.1f} GiB free on payment-db")
            if slot["retained_from_restart_bytes"] > WAL_CAP:
                raise ChaosConfigError(f"stopped: the slot holds {slot['retained_from_restart_bytes']} bytes")
            if slot["retained_from_restart_bytes"] >= WAL_TARGET:
                break
            if len(steps) > MAX_STEPS:
                raise ChaosConfigError(f"stopped: {MAX_STEPS} WAL steps did not reach {WAL_TARGET} bytes")
            cdc.make_wal(env, SWITCHES_PER_STEP)
        wal_ready = datetime.now(UTC)
        observed["wal_steps"] = steps
        observed["slot_while_stopped"] = ss.replication_slot(env)
        assert observed["slot_while_stopped"]["active"] is False
        assert observed["slot_while_stopped"]["wal_status"] in ("reserved", "extended"), observed

        # The real alert: the exporter's value, then ReplicationSlotWALHigh after its 5 min `for`.
        wait_until(
            lambda: (_exporter_wal(env) or 0) > 1e9, timeout=180, interval=10, message="exporter WAL value <= 1e9"
        )
        alert = wait_for_firing_alert(env, "ReplicationSlotWALHigh", {"slot_name": SLOT}, timeout=660)
        fired_after = (datetime.now(UTC) - wal_ready).total_seconds()
        ss.write_evidence(
            "replication-slot-wal-alert.txt",
            alert_evidence_text(alert, context="M6 F3: Kafka Connect stopped, slot holds > 1 GB WAL (edl-chaos)"),
        )
        observed["exporter_wal_at_alert"] = _exporter_wal(env)
        # Kafka is up and the stream is idle, not stalled: the idle report keeps StreamingStalled quiet.
        observed["streaming_stalled_firing"] = find_firing_alert(env, "StreamingStalled") is not None
        assert observed["streaming_stalled_firing"] is False, "StreamingStalled fired for an idle, healthy stream"
        stopped_for = (datetime.now(UTC) - started).total_seconds()
    finally:
        compose("start", "kafka-connect", profiles=P, env=env, timeout=300)

    # Recovery: Connect resumes the connector from its stored offsets (wait up to 10 min, as in F2).
    connect_back = datetime.now(UTC)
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
        restart_reason = f"not resumed {AUTO_RECOVERY_S} s after Connect started ({ss.connector_states(env)})"
        ss.restart_connector(env)
        wait_until(lambda: ss.connector_running(env), timeout=180, interval=5, message="connector not RUNNING")
        ss.wait_published(env, offsets_before, 13, timeout=300)
    resumed_after = (datetime.now(UTC) - connect_back).total_seconds()
    observed["connector_states_after_start"] = states_seen

    # The slot drains: Debezium confirms the LSN (heartbeat every 10 s) and restart_lsn moves on.
    def drained() -> bool:
        slot = ss.replication_slot(env)
        return slot["active"] and slot["retained_bytes"] < 1_000_000 and slot["retained_from_restart_bytes"] < 128 * MiB

    wait_until(drained, timeout=600, interval=10, message=f"the slot did not drain: {ss.replication_slot(env)}")
    drained_after = (datetime.now(UTC) - connect_back).total_seconds()
    slot_after = ss.replication_slot(env)

    # Recorded, not asserted: at its next checkpoint Postgres may keep old segments for reuse
    # (up to max_wal_size, 1 GB), so pg_wal on disk need not shrink at once. What must shrink is
    # the WAL the slot holds (above).
    peak_wal = max(step["pg_wal_bytes"] for step in steps)
    disk_after = cdc.payment_db_disk(env)
    wait_until(
        lambda: find_firing_alert(env, "ReplicationSlotWALHigh", {"slot_name": SLOT}) is None,
        timeout=300,
        interval=10,
        message="ReplicationSlotWALHigh did not clear",
    )

    batch, committed = ss.wait_caught_up(env, timeout=600)
    offsets_after = ss.end_offsets(env)
    delta = sum(offsets_after.values()) - sum(offsets_before.values())
    assert delta >= 13, f"expected at least 13 new events (10 inserts, 3 updates), got {delta}"
    state = ss.stream_state(env, P)
    comparison = _assert_source_equals_silver(env, state)
    dlq_before = len(state_before["dlq"]["payments_cdc"])
    dlq_after = len(state["dlq"]["payments_cdc"])
    assert dlq_after == dlq_before, "the filler table must not reach the stream"
    cdc.drop_wal_filler(env)
    memory = check_memory("F3 after recovery")

    evidence = {
        "scenario": "F3 replication slot holds WAL while Debezium is stopped",
        "started_at": started.isoformat(timespec="seconds"),
        "kafka_connect_stopped_seconds": round(stopped_for),
        "changes_while_stopped": {"inserted": len(ids), "updated": 3},
        "wal_written_with": f"{len(steps) - 1} steps of {SWITCHES_PER_STEP} WAL switches in {cdc.WAL_FILLER_TABLE}",
        "observed": observed,
        "alert": {
            "name": "ReplicationSlotWALHigh",
            "active_at": alert.get("activeAt"),
            "fired_seconds_after_wal_target": round(fired_after),
        },
        "connector_recovered_without_restart": restart_reason is None,
        "connector_restart_reason": restart_reason,
        "connector_resumed_seconds_after_start": round(resumed_after),
        "slot_drained_seconds_after_start": round(drained_after),
        "slot_after": slot_after,
        "pg_wal_bytes": {"peak": peak_wal, "after_drain": disk_after["pg_wal_bytes"]},
        "topic_offsets": {"before": offsets_before, "after": offsets_after, "delta": delta},
        "stream_checkpoint": {"batch": batch, "offsets": committed},
        "source_vs_silver": {k: comparison[k] for k in ("source_count", "silver_count", "source_checksum")},
        "dlq_entries": {"before": dlq_before, "after": dlq_after},
        "edl_chaos_memory_gib": round(memory / GiB, 2),
    }
    ss.write_evidence("f3-replication-slot-wal.json", json.dumps(evidence, indent=2, default=str))
