"""Helpers for the M6 Group 2a chaos tests: Kafka, Kafka Connect, the stream and Silver (spec §5.2, §10.2).

Every Compose call goes through :func:`chaos_support.compose`, so it is pinned to ``-p edl-chaos``.
Kafka is reached with its own CLI inside the edl-chaos ``kafka`` container; the stream's progress
is read from its Spark checkpoint in the platform bucket; Silver is read by a one-shot Spark
container (``tests/chaos/stream_checks.py``) that starts no Spark cluster (``--no-deps``,
``SPARK_MASTER=local[2]``).
"""

from __future__ import annotations

import json
import re
import subprocess
from collections.abc import Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
from chaos_support import (
    REPO_ROOT,
    ChaosConfigError,
    compose,
    container_for_service,
    postgres_table_state,
    rows_checksum,
    wait_until,
)

TOPIC = "nexus.payment_db.public.payments"
QUERY_NAME = "stream_payments_cdc"
DLQ_NAME = "payments_cdc"
CONNECTOR = "payments-cdc"
CONNECTOR_FILE = REPO_ROOT / "ingestion" / "debezium" / "payments-cdc.json"
# Payments the chaos tests write straight to Kafka (no source row): far above the source's ids.
SYNTHETIC_PAYMENT_ID_FLOOR = 9_000_000
PAYMENT_COLUMNS = (
    "payment_id",
    "policy_id",
    "customer_id",
    "amount",
    "currency",
    "due_date",
    "payment_date",
    "method",
    "status",
    "created_at",
    "updated_at",
)
SPARK_ONE_SHOT = ("run", "--rm", "--no-deps", "-e", "SPARK_MASTER=local[2]", "-e", "SPARK_DRIVER_MEMORY=768m")


# ------------------------------------------------------------------ Kafka


def kafka_cli(
    tool: str, *args: str, env: dict[str, str], input_text: str | None = None, timeout: int = 60, check: bool = True
) -> subprocess.CompletedProcess[str]:
    """Run one Kafka CLI tool inside the edl-chaos kafka container."""
    return compose(
        "exec",
        "-T",
        "kafka",
        f"/opt/kafka/bin/{tool}",
        "--bootstrap-server",
        "localhost:9092",
        *args,
        env=env,
        timeout=timeout,
        check=check,
        input_text=input_text,
    )


def end_offsets(env: dict[str, str], topic: str = TOPIC) -> dict[int, int]:
    """Latest offset per partition of ``topic``."""
    result = kafka_cli("kafka-get-offsets.sh", "--topic", topic, "--time", "-1", env=env)
    offsets: dict[int, int] = {}
    for line in result.stdout.splitlines():
        parts = line.strip().split(":")
        if len(parts) == 3 and parts[0] == topic:
            offsets[int(parts[1])] = int(parts[2])
    if not offsets:
        raise ChaosConfigError(f"no offsets for {topic}: {result.stdout[-500:]} {result.stderr[-500:]}")
    return offsets


def read_record(env: dict[str, str], partition: int, offset: int, topic: str = TOPIC) -> tuple[str, str]:
    """The key and value of one Kafka record, as text."""
    result = kafka_cli(
        "kafka-console-consumer.sh",
        "--topic",
        topic,
        "--partition",
        str(partition),
        "--offset",
        str(offset),
        "--max-messages",
        "1",
        "--timeout-ms",
        "20000",
        "--property",
        "print.key=true",
        "--property",
        "key.separator=\t",
        env=env,
        timeout=60,
    )
    lines = [line for line in result.stdout.splitlines() if "\t" in line]
    if not lines:
        raise ChaosConfigError(f"no record at {topic}:{partition}:{offset}: {result.stderr[-500:]}")
    key, _, value = lines[0].partition("\t")
    return key, value


def produce(env: dict[str, str], records: Sequence[tuple[str, str]], topic: str = TOPIC) -> None:
    """Send key/value text records to ``topic`` (one line each; neither may hold a tab or newline)."""
    lines = []
    for key, value in records:
        if any(ch in key + value for ch in "\t\n"):
            raise ChaosConfigError("a produced key or value may not contain a tab or newline")
        lines.append(f"{key}\t{value}")
    kafka_cli(
        "kafka-console-producer.sh",
        "--topic",
        topic,
        "--property",
        "parse.key=true",
        "--property",
        "key.separator=\t",
        "--producer-property",
        "acks=all",
        env=env,
        input_text="\n".join(lines) + "\n",
        timeout=60,
    )


def published_since(env: dict[str, str], before: dict[int, int], topic: str = TOPIC) -> int:
    """How many records the topic gained since ``before``."""
    return sum(end_offsets(env, topic).values()) - sum(before.values())


def wait_published(
    env: dict[str, str], before: dict[int, int], count: int, *, timeout: float = 120, topic: str = TOPIC
) -> int:
    """Wait until the topic holds ``count`` more records than ``before`` (Debezium published them)."""
    return wait_until(
        lambda: published_since(env, before, topic) >= count and published_since(env, before, topic),
        timeout=timeout,
        interval=3,
        message=f"Debezium did not publish {count} new event(s)",
    )


def last_record(env: dict[str, str]) -> tuple[int, int]:
    """(partition, offset) of the newest record in the fullest partition."""
    offsets = end_offsets(env)
    partition = max(offsets, key=lambda p: offsets[p])
    if offsets[partition] == 0:
        raise ChaosConfigError(f"{TOPIC} is empty")
    return partition, offsets[partition] - 1


# ------------------------------------------------------------------ Kafka Connect


def connect_url(env: dict[str, str]) -> str:
    return f"http://127.0.0.1:{env.get('KAFKA_CONNECT_HOST_PORT', '8086')}"


def connector_status(env: dict[str, str], connector: str = CONNECTOR) -> dict[str, Any]:
    response = httpx.get(f"{connect_url(env)}/connectors/{connector}/status", timeout=10)
    response.raise_for_status()
    return response.json()


def connector_running(env: dict[str, str], connector: str = CONNECTOR) -> bool:
    try:
        body = connector_status(env, connector)
    except httpx.HTTPError:
        return False
    tasks = body.get("tasks", [])
    return (
        body.get("connector", {}).get("state") == "RUNNING"
        and bool(tasks)
        and all(task.get("state") == "RUNNING" for task in tasks)
    )


def connector_states(env: dict[str, str], connector: str = CONNECTOR) -> str:
    """``connector=<state> tasks=<state,...>`` or the error, for logs and evidence."""
    try:
        body = connector_status(env, connector)
    except httpx.HTTPError as exc:
        return f"unreachable ({type(exc).__name__})"
    tasks = ",".join(str(task.get("state")) for task in body.get("tasks", []))
    return f"connector={body.get('connector', {}).get('state')} tasks={tasks or '-'}"


def restart_connector(env: dict[str, str], connector: str = CONNECTOR) -> None:
    """The documented recovery (rb-streaming-restart.md): restart the connector and its tasks."""
    response = httpx.post(
        f"{connect_url(env)}/connectors/{connector}/restart",
        params={"includeTasks": "true", "onlyFailed": "false"},
        timeout=30,
    )
    if response.status_code not in (200, 202, 204):
        raise ChaosConfigError(f"connector restart failed: {response.status_code} {response.text[:300]}")


def register_connector(env: dict[str, str], path: Path) -> str:
    """Register one connector from its JSON file and wait until it is RUNNING; returns its name."""
    spec = json.loads(path.read_text(encoding="utf-8"))
    name = spec["name"]
    response = httpx.put(f"{connect_url(env)}/connectors/{name}/config", json=spec["config"], timeout=30)
    response.raise_for_status()
    wait_until(lambda: connector_running(env, name), timeout=120, message=f"{name} connector is not RUNNING")
    return name


def register_payments_connector(env: dict[str, str]) -> None:
    """Register only the payments connector (the payments stacks run no policy outbox)."""
    register_connector(env, CONNECTOR_FILE)


def configure_cdc(env: dict[str, str], dbname: str) -> None:
    """One database's half of scripts/init_cdc.py: the debezium role, grants and publication."""
    from scripts import init_cdc

    target = next(t for t in init_cdc.TARGETS if t.dbname == dbname)
    init_cdc.configure_postgres(
        target,
        superuser_pw=env["POSTGRES_SUPERUSER_PASSWORD"],
        debezium_pw=env["DEBEZIUM_DB_PASSWORD"],
    )


def configure_payment_cdc(env: dict[str, str]) -> None:
    configure_cdc(env, "payment_db")


# ------------------------------------------------------------------ source database


def _payment_db(env: dict[str, str]):
    import psycopg

    return psycopg.connect(
        host="127.0.0.1",
        port=int(env.get("PAYMENT_DB_HOST_PORT", "5435")),
        dbname="payment_db",
        user="payment_app",
        password=env["PAYMENT_DB_APP_PASSWORD"],
        autocommit=True,
        connect_timeout=5,
    )


def insert_payments(env: dict[str, str], count: int, *, tag: str) -> list[int]:
    """Insert ``count`` clean PENDING payments (they pass PAY-001..003); returns their ids.

    Values are already in Silver's standard form (upper-case method), so a source row and its
    Silver row compare equal field by field.
    """
    due = date(2026, 12, 31)
    with _payment_db(env) as conn:
        rows = conn.execute(
            "INSERT INTO payments (policy_id, customer_id, amount, currency, due_date, method, status) "
            "SELECT 1000 + g, 2000 + g, (10 + g)::numeric(12,2), 'USD', %s, %s, 'PENDING' "
            "FROM generate_series(1, %s) AS g RETURNING payment_id",
            (due, f"CHAOS-{tag}".upper()[:20], count),
        ).fetchall()
    return [row[0] for row in rows]


def complete_payments(env: dict[str, str], payment_ids: Sequence[int]) -> None:
    """Move payments to COMPLETED with a payment_date (an update CDC event each)."""
    with _payment_db(env) as conn:
        conn.execute(
            "UPDATE payments SET status = 'COMPLETED', payment_date = now() WHERE payment_id = ANY(%s)",
            (list(payment_ids),),
        )


def payment_db_ready(env: dict[str, str]) -> bool:
    try:
        with _payment_db(env) as conn:
            return conn.execute("SELECT 1").fetchone()[0] == 1
    except Exception:  # noqa: BLE001 - keep polling
        return False


def replication_slot(env: dict[str, str]) -> dict[str, Any]:
    """The Debezium slot: active, its confirmed LSN and the WAL bytes it holds back."""
    import psycopg

    with psycopg.connect(
        host="127.0.0.1",
        port=int(env.get("PAYMENT_DB_HOST_PORT", "5435")),
        dbname="payment_db",
        user="postgres",
        password=env["POSTGRES_SUPERUSER_PASSWORD"],
        autocommit=True,
        connect_timeout=5,
    ) as conn:
        row = conn.execute(
            "SELECT active, confirmed_flush_lsn::text, pg_current_wal_lsn()::text, "
            "pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint, "
            "pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)::bigint, wal_status "
            "FROM pg_replication_slots WHERE slot_name = 'debezium_payments_slot'"
        ).fetchone()
    if row is None:
        raise ChaosConfigError("the debezium_payments_slot replication slot does not exist")
    return {
        "active": row[0],
        "confirmed_flush_lsn": row[1],
        "current_wal_lsn": row[2],
        "retained_bytes": row[3],
        # From restart_lsn: the WAL Postgres must keep on disk for the slot.
        "retained_from_restart_bytes": row[4],
        "wal_status": row[5],
    }


def source_payments(env: dict[str, str]) -> tuple[int, str, list[tuple[Any, ...]]]:
    """Count, checksum and rows of the whole source payments table."""
    return postgres_table_state(
        "payments",
        PAYMENT_COLUMNS,
        ["payment_id"],
        source_prefix="payment",
        dbname="payment_db",
        default_port=5435,
    )


# ------------------------------------------------------------------ the stream's checkpoint


def checkpoint_store():
    from ingestion.objectstore import S3ObjectStore

    return S3ObjectStore.from_env("platform", component="spark_streaming")


def committed_offsets(query: str = QUERY_NAME, topic: str = TOPIC) -> tuple[int | None, dict[int, int]]:
    """The last committed micro-batch and the Kafka end offsets it consumed up to."""
    store = checkpoint_store()
    prefix = f"checkpoints/{query}/"
    commits = [key for key in store.list(prefix + "commits/") if key.rsplit("/", 1)[-1].isdigit()]
    if not commits:
        return None, {}
    last = max(int(key.rsplit("/", 1)[-1]) for key in commits)
    text = store.get(f"{prefix}offsets/{last}").decode("utf-8")
    source = json.loads(text.strip().splitlines()[-1])
    return last, {int(p): int(o) for p, o in source.get(topic, {}).items()}


def caught_up(env: dict[str, str], query: str = QUERY_NAME, topic: str = TOPIC) -> bool:
    """True when the last committed micro-batch reached the topic's end offsets."""
    _, committed = committed_offsets(query, topic)
    latest = end_offsets(env, topic)
    return all(committed.get(p, 0) >= o for p, o in latest.items())


def wait_caught_up(
    env: dict[str, str], *, timeout: float = 300, query: str = QUERY_NAME, topic: str = TOPIC
) -> tuple[int | None, dict[int, int]]:
    wait_until(lambda: caught_up(env, query, topic), timeout=timeout, interval=5, message=f"{query} did not catch up")
    return committed_offsets(query, topic)


# ------------------------------------------------------------------ Spark one-shots


def spark_one_shot(
    env: dict[str, str], profiles: Sequence[str], script: str, *args: str, role: str = "STREAMING", timeout: int = 600
) -> subprocess.CompletedProcess[str]:
    """Run one script in a throwaway Spark container (local mode, no cluster)."""
    return compose(
        *SPARK_ONE_SHOT,
        "-e",
        f"SPARK_STORAGE_ROLE={role}",
        "spark",
        script,
        *args,
        profiles=profiles,
        env=env,
        timeout=timeout,
    )


def last_json_line(text: str) -> dict[str, Any]:
    for line in reversed(text.splitlines()):
        line = line.strip()
        if line.startswith("{") and line.endswith("}"):
            return json.loads(line)
    raise ChaosConfigError(f"no JSON line in the output: {text[-1500:]}")


def stream_state(env: dict[str, str], profiles: Sequence[str]) -> dict[str, Any]:
    """Silver payments, Bronze CDC, the DLQ and the replay ledger, read by Spark."""
    result = spark_one_shot(env, profiles, "/opt/edl/tests/chaos/stream_checks.py", "status")
    return last_json_line(result.stdout)


# ------------------------------------------------------------------ comparisons


def _norm(value: Any) -> Any:
    if isinstance(value, datetime):
        aware = value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
        return aware.isoformat(timespec="microseconds")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    return value


def source_checksum(rows: Sequence[Sequence[Any]]) -> str:
    return rows_checksum([[_norm(value) for value in row] for row in rows])


def silver_live_rows(state: dict[str, Any], *, synthetic: bool = False) -> list[dict[str, Any]]:
    """Silver rows that are not deleted; source-backed ones, or only the chaos-made ones."""
    rows = [row for row in state["silver"]["rows"] if not row["_is_deleted"]]
    if synthetic:
        return [row for row in rows if row["payment_id"] >= SYNTHETIC_PAYMENT_ID_FLOOR]
    return [row for row in rows if row["payment_id"] < SYNTHETIC_PAYMENT_ID_FLOOR]


def silver_checksum(rows: Sequence[dict[str, Any]]) -> str:
    ordered = sorted(rows, key=lambda row: row["payment_id"])
    return rows_checksum([[row[name] for name in PAYMENT_COLUMNS] for row in ordered])


def compare_source_and_silver(env: dict[str, str], state: dict[str, Any]) -> dict[str, Any]:
    """Source payments vs Silver live rows: counts, checksums and the ids that differ."""
    count, _, rows = source_payments(env)
    source = {row[0]: [_norm(v) for v in row] for row in rows}
    silver = {row["payment_id"]: [row[name] for name in PAYMENT_COLUMNS] for row in silver_live_rows(state)}
    differing = sorted(pid for pid in source.keys() & silver.keys() if source[pid] != silver[pid])
    return {
        "source_count": count,
        "silver_count": len(silver),
        "source_checksum": rows_checksum([source[pid] for pid in sorted(source)]),
        "silver_checksum": rows_checksum([silver[pid] for pid in sorted(silver)]),
        "missing_in_silver": sorted(source.keys() - silver.keys())[:20],
        "extra_in_silver": sorted(silver.keys() - source.keys())[:20],
        "differing": differing[:20],
        "example": None if not differing else {"source": source[differing[0]], "silver": silver[differing[0]]},
    }


# ------------------------------------------------------------------ logs


def container_logs(service: str, *, since: datetime) -> str:
    """Logs of one edl-chaos container since ``since`` (stdout and stderr)."""
    name = container_for_service(service)
    stamp = since.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    result = subprocess.run(
        ["docker", "logs", "--since", stamp, name], capture_output=True, text=True, timeout=60, check=False
    )
    return result.stdout + "\n" + result.stderr


MICRO_BATCH_RE = re.compile(r"\{.*\"stream_micro_batch\".*\}")


def micro_batches(service: str, *, since: datetime) -> list[dict[str, Any]]:
    """The stream's ``stream_micro_batch`` log events since ``since``."""
    events = []
    for line in container_logs(service, since=since).splitlines():
        match = MICRO_BATCH_RE.search(line)
        if not match:
            continue
        try:
            event = json.loads(match.group(0))
        except ValueError:
            continue
        if event.get("event") == "stream_micro_batch" or "stream_micro_batch" in event.values():
            events.append(event)
    return events


def utc_now() -> datetime:
    return datetime.now(UTC)


def seconds_since(moment: datetime) -> float:
    return (utc_now() - moment) / timedelta(seconds=1)


def evidence_dir() -> Path:
    path = REPO_ROOT / "docs" / "runbooks" / "evidence" / "m6-group2"
    path.mkdir(parents=True, exist_ok=True)
    return path


def write_evidence(filename: str, text: str) -> Path:
    path = evidence_dir() / filename
    path.write_text(text, encoding="utf-8")
    return path
