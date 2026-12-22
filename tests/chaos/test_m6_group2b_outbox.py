"""Group 2b F12: the policy outbox keeps committed events while their delivery is interrupted.

Spec §4.3, §5.2, §10.2, ADR-020. Runs only in the disposable edl-chaos project, marked `chaos`.
The stack is policy-db, policy-service, Debezium (policy-outbox), Kafka, stream-policy-events,
the lake and monitoring (tests/chaos/conftest.py). The rolled-back half of F12 is the Java
integration test ``PolicyApiIT#rolledBackTransactionProducesNoPolicyAndNoOutboxEvent``; it runs
with Maven, not here.

- F12a: Kafka Connect is stopped while policies are sold. The committed outbox rows wait in
  policy_db; after Connect starts, each one is in Kafka exactly once and in Silver exactly once.
- F12b: Kafka Connect is killed (SIGKILL) right after a burst of sales, so it cannot store its
  offsets. Delivery is at least once: Kafka may hold some events twice, and Silver must still hold
  each event exactly once (EVT-001 dedup on event_id).
"""

from __future__ import annotations

import json
from collections import Counter
from datetime import UTC, datetime
from typing import Any

import cdc_support as cdc
import pytest
import stream_support as ss
from chaos_support import GROUP2A_PROFILES, check_memory, compose, service_running, wait_until

pytestmark = pytest.mark.chaos
CHAOS_GROUP = "group2b_outbox"
P = GROUP2A_PROFILES
TOPIC = cdc.POLICY_TOPIC
AUTO_RECOVERY_S = 600


def _policy_state(env: dict[str, str]) -> dict[str, Any]:
    result = ss.spark_one_shot(env, P, "/opt/edl/tests/chaos/stream_checks.py", "policy-status")
    return ss.last_json_line(result.stdout)


def _wait_stream(env: dict[str, str]) -> tuple[int | None, dict[int, int]]:
    return ss.wait_caught_up(env, timeout=600, query=cdc.POLICY_QUERY, topic=TOPIC)


def _wait_delivery(env: dict[str, str], before: dict[int, int], count: int) -> dict[str, Any]:
    """Wait for the connector to deliver ``count`` events by itself; restart it only after 10 min."""
    started = datetime.now(UTC)
    states: list[str] = []

    def delivered() -> bool:
        state = ss.connector_states(env, cdc.POLICY_CONNECTOR)
        if not states or states[-1] != state:
            states.append(state)
        return ss.connector_running(env, cdc.POLICY_CONNECTOR) and ss.published_since(env, before, TOPIC) >= count

    restart_reason = None
    try:
        wait_until(delivered, timeout=AUTO_RECOVERY_S, interval=10, message="the outbox connector did not resume")
    except AssertionError:
        restart_reason = f"not resumed {AUTO_RECOVERY_S} s after Connect started"
        ss.restart_connector(env, cdc.POLICY_CONNECTOR)
        wait_until(lambda: ss.connector_running(env, cdc.POLICY_CONNECTOR), timeout=180, interval=5)
        ss.wait_published(env, before, count, timeout=300, topic=TOPIC)
    return {
        "connector_states": states,
        "recovered_without_restart": restart_reason is None,
        "restart_reason": restart_reason,
        "resumed_seconds": round((datetime.now(UTC) - started).total_seconds()),
    }


def _assert_silver_once_each(state: dict[str, Any], outbox_ids: set[str]) -> dict[str, Any]:
    silver = Counter(state["silver"]["event_ids"])
    twice = sorted(event_id for event_id, n in silver.items() if n > 1)
    missing = sorted(outbox_ids - silver.keys())
    extra = sorted(silver.keys() - outbox_ids)
    assert twice == [], f"Silver holds events more than once: {twice[:10]}"
    assert missing == [], f"outbox events missing from Silver: {missing[:10]}"
    assert extra == [], f"Silver events with no outbox row: {extra[:10]}"
    return {"silver_events": sum(silver.values()), "outbox_events": len(outbox_ids)}


def test_f12a_outbox_waits_while_connect_is_stopped(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    _wait_stream(env)
    known = {row["event_id"] for row in cdc.outbox_events(env)}
    offsets_before = ss.end_offsets(env, TOPIC)
    started = datetime.now(UTC)

    try:
        compose("stop", "kafka-connect", profiles=P, env=env, timeout=180)
        wait_until(lambda: not service_running("kafka-connect"), timeout=60, message="kafka-connect did not stop")
        # 5 sales and 2 activations: 7 committed outbox rows, none delivered yet.
        policy_ids = cdc.create_policies(env, 5, first_customer=200)
        cdc.activate_policies(env, policy_ids[:2])
        new_rows = [row for row in cdc.outbox_events(env) if row["event_id"] not in known]
        assert len(new_rows) == 7, f"expected 7 new outbox rows, found {len(new_rows)}"
        published_while_stopped = ss.published_since(env, offsets_before, TOPIC)
        assert published_while_stopped == 0, "nothing can be published while Connect is stopped"
        stopped_for = (datetime.now(UTC) - started).total_seconds()
    finally:
        compose("start", "kafka-connect", profiles=P, env=env, timeout=300)

    recovery = _wait_delivery(env, offsets_before, len(new_rows))
    batch, committed = _wait_stream(env)
    all_outbox = {row["event_id"] for row in cdc.outbox_events(env)}
    in_kafka = Counter(cdc.topic_event_ids(env, expected=len(all_outbox)))
    new_ids = [row["event_id"] for row in new_rows]
    kafka_copies = {event_id: in_kafka[event_id] for event_id in new_ids}
    # Connect was stopped cleanly and had stored its offsets: exactly one Kafka record each.
    assert all(n == 1 for n in kafka_copies.values()), f"expected exactly one Kafka record each: {kafka_copies}"

    state = _policy_state(env)
    silver = _assert_silver_once_each(state, all_outbox)
    assert state["dlq"] == [], state["dlq"]
    memory = check_memory("F12a after recovery")
    evidence = {
        "scenario": "F12a outbox delivery paused: Kafka Connect stopped while policies are sold",
        "started_at": started.isoformat(timespec="seconds"),
        "kafka_connect_stopped_seconds": round(stopped_for),
        "outbox_rows_while_stopped": len(new_rows),
        "event_types": dict(Counter(row["event_type"] for row in new_rows)),
        "published_while_stopped": published_while_stopped,
        "recovery": recovery,
        "kafka_records_per_new_event": sorted(Counter(kafka_copies.values()).items()),
        "silver": silver,
        "quarantine_count": state["quarantine_count"],
        "stream_checkpoint": {"batch": batch, "offsets": committed},
        "edl_chaos_memory_gib": round(memory / 1024**3, 2),
    }
    ss.write_evidence("f12a-outbox-connect-stopped.json", json.dumps(evidence, indent=2, default=str))


def test_f12b_connect_killed_during_delivery(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    _wait_stream(env)
    known = {row["event_id"] for row in cdc.outbox_events(env)}
    offsets_before = ss.end_offsets(env, TOPIC)
    started = datetime.now(UTC)

    try:
        # A burst while Connect runs, then SIGKILL at once: no clean shutdown, no offset commit.
        burst = cdc.create_policies(env, 15, first_customer=300)
        compose("kill", "kafka-connect", profiles=P, env=env, timeout=120)
        wait_until(lambda: not service_running("kafka-connect"), timeout=60, message="kafka-connect is still up")
        delivered_before_kill = ss.published_since(env, offsets_before, TOPIC)
        # More sales while it is down.
        after_kill = cdc.create_policies(env, 10, first_customer=400)
        new_rows = [row for row in cdc.outbox_events(env) if row["event_id"] not in known]
        assert len(new_rows) == 25, f"expected 25 new outbox rows, found {len(new_rows)}"
        down_for = (datetime.now(UTC) - started).total_seconds()
    finally:
        compose("start", "kafka-connect", profiles=P, env=env, timeout=300)

    recovery = _wait_delivery(env, offsets_before, len(new_rows))
    # Let a resent tail arrive too: wait until the topic stops growing for 30 s.
    last = {"total": -1}

    def settled() -> bool:
        total = ss.published_since(env, offsets_before, TOPIC)
        stable = total == last["total"]
        last["total"] = total
        return stable

    wait_until(settled, timeout=300, interval=30, message="the topic kept growing")
    batch, committed = _wait_stream(env)
    all_outbox = {row["event_id"] for row in cdc.outbox_events(env)}
    in_kafka = Counter(cdc.topic_event_ids(env, expected=len(all_outbox)))
    new_ids = [row["event_id"] for row in new_rows]
    missing_in_kafka = [event_id for event_id in new_ids if in_kafka[event_id] == 0]
    assert missing_in_kafka == [], f"committed outbox events never reached Kafka: {missing_in_kafka}"
    duplicated = {event_id: in_kafka[event_id] for event_id in new_ids if in_kafka[event_id] > 1}

    state = _policy_state(env)
    silver = _assert_silver_once_each(state, all_outbox)
    assert state["dlq"] == [], state["dlq"]
    memory = check_memory("F12b after recovery")
    evidence = {
        "scenario": "F12b outbox delivery interrupted: Kafka Connect killed (SIGKILL) after a burst",
        "started_at": started.isoformat(timespec="seconds"),
        "kafka_connect_down_seconds": round(down_for),
        "policies_sold": {"burst_before_kill": len(burst), "while_down": len(after_kill)},
        "outbox_rows": len(new_rows),
        "delivered_before_kill": delivered_before_kill,
        "recovery": recovery,
        "topic_records_added": ss.published_since(env, offsets_before, TOPIC),
        "events_in_kafka_more_than_once": len(duplicated),
        "max_copies_in_kafka": max(duplicated.values(), default=1),
        "silver": silver,
        "quarantine_count": state["quarantine_count"],
        "stream_checkpoint": {"batch": batch, "offsets": committed},
        "edl_chaos_memory_gib": round(memory / 1024**3, 2),
    }
    ss.write_evidence("f12b-outbox-connect-killed.json", json.dumps(evidence, indent=2, default=str))
