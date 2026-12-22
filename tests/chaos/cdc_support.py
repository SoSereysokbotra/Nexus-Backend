"""Helpers for the M6 Group 2b chaos tests: retained WAL (F3) and the policy outbox (F12).

Spec §4.3, §5.2, §10.2, §12.2. Every Compose call goes through :func:`chaos_support.compose`,
so it is pinned to ``-p edl-chaos``. Nothing here drops a replication slot.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date, timedelta
from typing import Any

import httpx
from chaos_support import REPO_ROOT, ChaosConfigError, compose

# ------------------------------------------------------------------ F3: retained WAL

WAL_FILLER_TABLE = "chaos_wal_filler"
# The disposable table is not in dbz_payments_pub, so its rows never reach Kafka. Each step adds
# one small row and switches to a new 16 MiB WAL segment: the slot keeps every segment.
WAL_STEP_SQL = (
    f"CREATE TABLE IF NOT EXISTS {WAL_FILLER_TABLE} (id bigserial PRIMARY KEY, pad text NOT NULL); "
    "DO $$ BEGIN FOR i IN 1..{switches} LOOP "
    f"INSERT INTO {WAL_FILLER_TABLE} (pad) VALUES (repeat('x', 100)); PERFORM pg_switch_wal(); "
    "END LOOP; END $$;"
)


def _payment_superuser(env: dict[str, str]):
    import psycopg

    return psycopg.connect(
        host="127.0.0.1",
        port=int(env.get("PAYMENT_DB_HOST_PORT", "5435")),
        dbname="payment_db",
        user="postgres",
        password=env["POSTGRES_SUPERUSER_PASSWORD"],
        autocommit=True,
        connect_timeout=5,
    )


def payment_setting(env: dict[str, str], name: str) -> str:
    with _payment_superuser(env) as conn:
        return str(conn.execute(f"SHOW {name}").fetchone()[0])


def make_wal(env: dict[str, str], switches: int) -> None:
    """Write about ``switches`` x 16 MiB of WAL through the disposable filler table."""
    if not 1 <= switches <= 16:
        raise ChaosConfigError("make_wal writes at most 16 segments per step")
    with _payment_superuser(env) as conn:
        conn.execute(WAL_STEP_SQL.replace("{switches}", str(switches)))


def drop_wal_filler(env: dict[str, str]) -> None:
    """Remove the disposable table (never the slot)."""
    with _payment_superuser(env) as conn:
        conn.execute(f"DROP TABLE IF EXISTS {WAL_FILLER_TABLE}")


def payment_db_disk(env: dict[str, str]) -> dict[str, int]:
    """Free and total bytes of the payment-db data volume, and the size of pg_wal."""
    result = compose(
        "exec",
        "-T",
        "payment-db",
        "sh",
        "-c",
        "df -k /var/lib/postgresql/data | tail -1; du -sk /var/lib/postgresql/data/pg_wal",
        env=env,
        timeout=60,
    )
    lines = [line.split() for line in result.stdout.splitlines() if line.strip()]
    if len(lines) < 2:
        raise ChaosConfigError(f"could not read payment-db disk use: {result.stdout[-500:]}")
    df, du = lines[0], lines[1]
    return {"total_bytes": int(df[1]) * 1024, "free_bytes": int(df[3]) * 1024, "pg_wal_bytes": int(du[0]) * 1024}


# ------------------------------------------------------------------ F12: the policy outbox

POLICY_TOPIC = "nexus.policy.events"
POLICY_QUERY = "stream_policy_events"
POLICY_CONNECTOR = "policy-outbox"
POLICY_CONNECTOR_FILE = REPO_ROOT / "ingestion" / "debezium" / "policy-outbox.json"
POLICY_TYPES = ("AUTO", "HOME", "HEALTH", "LIFE", "TRAVEL")


def policy_url(env: dict[str, str]) -> str:
    return f"http://127.0.0.1:{env.get('POLICY_SERVICE_HOST_PORT', '8082')}"


def _policy_headers(env: dict[str, str]) -> dict[str, str]:
    return {"Authorization": f"ApiKey {env['SIMULATOR_API_KEY']}"}


def create_policies(env: dict[str, str], count: int, *, first_customer: int) -> list[int]:
    """Sell ``count`` policies through the real API; each commits one PolicyCreated outbox row."""
    ids: list[int] = []
    start = date(2027, 1, 1)
    with httpx.Client(base_url=policy_url(env), headers=_policy_headers(env), timeout=30) as client:
        for n in range(count):
            body = {
                "customerId": first_customer + n,
                "policyType": POLICY_TYPES[n % len(POLICY_TYPES)],
                "premiumAmount": f"{50 + n}.00",
                "billingFrequency": "MONTHLY",
                "startDate": start.isoformat(),
                "endDate": (start + timedelta(days=364)).isoformat(),
            }
            response = client.post("/v1/policies", json=body)
            if response.status_code != 201:
                raise ChaosConfigError(f"policy create failed: {response.status_code} {response.text[:300]}")
            ids.append(int(response.json()["policyId"]))
    return ids


def activate_policies(env: dict[str, str], policy_ids: Sequence[int]) -> None:
    """PENDING -> ACTIVE, one PolicyActivated outbox row each."""
    with httpx.Client(base_url=policy_url(env), headers=_policy_headers(env), timeout=30) as client:
        for policy_id in policy_ids:
            response = client.post(f"/v1/policies/{policy_id}/activate")
            if response.status_code != 200:
                raise ChaosConfigError(f"activate {policy_id} failed: {response.status_code} {response.text[:300]}")


def policy_service_ready(env: dict[str, str]) -> bool:
    try:
        return httpx.get(f"{policy_url(env)}/actuator/health", timeout=5).status_code == 200
    except httpx.HTTPError:
        return False


def _policy_db(env: dict[str, str]):
    import psycopg

    return psycopg.connect(
        host="127.0.0.1",
        port=int(env.get("POLICY_DB_HOST_PORT", "5434")),
        dbname="policy_db",
        user="policy_app",
        password=env["POLICY_DB_APP_PASSWORD"],
        autocommit=True,
        connect_timeout=5,
    )


def outbox_events(env: dict[str, str]) -> list[dict[str, Any]]:
    """Every outbox row (the cleanup job removes only rows older than 24 h)."""
    with _policy_db(env) as conn:
        rows = conn.execute("SELECT id::text, aggregate_id, event_type FROM outbox ORDER BY occurred_at, id").fetchall()
    return [{"event_id": row[0], "policy_id": row[1], "event_type": row[2]} for row in rows]


def topic_event_ids(env: dict[str, str], topic: str = POLICY_TOPIC, *, expected: int) -> list[str]:
    """The ``event_id`` header of every record in ``topic``, in partition order (duplicates kept)."""
    import stream_support as ss

    total = sum(ss.end_offsets(env, topic).values())
    if total < expected:
        raise ChaosConfigError(f"{topic} holds {total} records, fewer than the {expected} expected")
    result = ss.kafka_cli(
        "kafka-console-consumer.sh",
        "--topic",
        topic,
        "--from-beginning",
        "--max-messages",
        str(total),
        "--timeout-ms",
        "30000",
        "--property",
        "print.headers=true",
        "--property",
        "print.value=false",
        env=env,
        timeout=120,
    )
    ids: list[str] = []
    for line in result.stdout.splitlines():
        for header in line.strip().split(","):
            name, _, value = header.partition(":")
            if name == "event_id" and value:
                ids.append(value.strip().strip('"'))
    if len(ids) != total:
        raise ChaosConfigError(f"read {len(ids)} event_id headers, but {topic} holds {total} records")
    return ids
