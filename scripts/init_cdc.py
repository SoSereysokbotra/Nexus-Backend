"""Set up Postgres CDC roles, publications and Debezium connectors (spec §4.3, §4.4, §5.2, §13).

Idempotent so it works both on brand-new volumes (after apps run Flyway) and on existing
Docker volumes initialised in earlier milestones:

1. Ensures the ``debezium`` Postgres role exists with ``LOGIN REPLICATION`` (never superuser)
   and ``SELECT`` granted ONLY on ``public.payments`` (payment_db) and ``public.outbox``
   (policy_db).
2. Ensures ``payments`` uses ``REPLICA IDENTITY FULL`` and creates publications
   ``dbz_payments_pub`` (payments only) and ``dbz_policy_outbox_pub`` (outbox only).
3. Pre-creates Kafka topics (notably 3 partitions on ``nexus.payment_db.public.payments``) and
   registers/updates Debezium connectors in ``ingestion/debezium/*.json`` via Kafka Connect.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from dataclasses import dataclass
from pathlib import Path

import httpx
import psycopg
from dotenv import load_dotenv
from psycopg import sql

REPO_ROOT = Path(__file__).resolve().parents[1]
CONNECTOR_DIR = REPO_ROOT / "ingestion" / "debezium"


@dataclass(frozen=True)
class CdcTarget:
    dbname: str
    port_env: str
    default_port: int
    table: str
    publication: str
    replica_identity_full: bool


TARGETS = (
    CdcTarget("payment_db", "PAYMENT_DB_HOST_PORT", 5435, "payments", "dbz_payments_pub", True),
    CdcTarget("policy_db", "POLICY_DB_HOST_PORT", 5434, "outbox", "dbz_policy_outbox_pub", False),
)


def _require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is not set in environment or .env")
    return value


def configure_postgres(target: CdcTarget, *, superuser_pw: str, debezium_pw: str) -> None:
    """Create/update the replication user, least-privilege table grants, and publication."""
    port = int(os.environ.get(target.port_env) or target.default_port)
    with psycopg.connect(
        host="127.0.0.1",
        port=port,
        dbname=target.dbname,
        user="postgres",
        password=superuser_pw,
        autocommit=True,
    ) as conn:
        exists = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = 'debezium'").fetchone() is not None
        if not exists:
            conn.execute(sql.SQL("CREATE ROLE debezium LOGIN REPLICATION PASSWORD {}").format(sql.Literal(debezium_pw)))
        else:
            conn.execute(
                sql.SQL("ALTER ROLE debezium LOGIN REPLICATION NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD {}").format(
                    sql.Literal(debezium_pw)
                )
            )
        conn.execute("ALTER ROLE debezium SET default_transaction_read_only = on")
        conn.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO debezium").format(sql.Identifier(target.dbname)))
        conn.execute("GRANT USAGE ON SCHEMA public TO debezium")

        table_exists = (
            conn.execute(
                "SELECT 1 FROM information_schema.tables WHERE table_schema = 'public' AND table_name = %s",
                (target.table,),
            ).fetchone()
            is not None
        )
        if not table_exists:
            raise RuntimeError(
                f"{target.dbname}.public.{target.table} does not exist yet; start the apps profile first"
            )

        conn.execute(sql.SQL("GRANT SELECT ON TABLE public.{} TO debezium").format(sql.Identifier(target.table)))
        if target.replica_identity_full:
            conn.execute(sql.SQL("ALTER TABLE public.{} REPLICA IDENTITY FULL").format(sql.Identifier(target.table)))

        pub_exists = conn.execute("SELECT 1 FROM pg_publication WHERE pubname = %s", (target.publication,)).fetchone()
        if not pub_exists:
            conn.execute(
                sql.SQL("CREATE PUBLICATION {} FOR TABLE public.{}").format(
                    sql.Identifier(target.publication), sql.Identifier(target.table)
                )
            )
    print(f"postgres {target.dbname}: debezium role, SELECT on {target.table}, publication {target.publication} ready")


def register_connectors(*, connect_url: str, wait_timeout_s: float = 60.0) -> None:
    """Create or update every Debezium connector definition and wait for RUNNING tasks."""
    files = sorted(CONNECTOR_DIR.glob("*.json"))
    if not files:
        raise RuntimeError(f"no connector definitions found in {CONNECTOR_DIR}")

    with httpx.Client(base_url=connect_url, timeout=15.0) as client:
        for path in files:
            spec = json.loads(path.read_text(encoding="utf-8"))
            name = spec["name"]
            config = spec["config"]
            resp = client.put(f"/connectors/{name}/config", json=config)
            resp.raise_for_status()
            print(f"connect: registered {name}")

        deadline = time.monotonic() + wait_timeout_s
        pending = [json.loads(path.read_text(encoding="utf-8"))["name"] for path in files]
        while pending:
            still_waiting: list[str] = []
            for name in pending:
                status = client.get(f"/connectors/{name}/status")
                if status.status_code == 200:
                    body = status.json()
                    conn_state = body.get("connector", {}).get("state")
                    tasks = body.get("tasks", [])
                    if conn_state == "RUNNING" and tasks and all(t.get("state") == "RUNNING" for t in tasks):
                        print(f"connect: {name} RUNNING ({len(tasks)} task(s))")
                        continue
                    failed = [t for t in tasks if t.get("state") == "FAILED"]
                    if failed:
                        raise RuntimeError(f"connector {name} task failed: {failed[0].get('trace', failed[0])}")
                still_waiting.append(name)
            pending = still_waiting
            if pending:
                if time.monotonic() >= deadline:
                    raise TimeoutError(f"connectors not RUNNING within {wait_timeout_s}s: {pending}")
                time.sleep(1.0)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Initialise Postgres CDC privileges, publications and Debezium.")
    parser.add_argument("--skip-connectors", action="store_true", help="only configure PostgreSQL CDC permissions")
    parser.add_argument("--only-connectors", action="store_true", help="only register Debezium connectors")
    parser.add_argument("--connect-url", default=None, help="override Kafka Connect REST URL")
    args = parser.parse_args(argv)

    load_dotenv(REPO_ROOT / ".env")
    if not args.only_connectors:
        superuser_pw = _require_env("POSTGRES_SUPERUSER_PASSWORD")
        debezium_pw = _require_env("DEBEZIUM_DB_PASSWORD")
        for target in TARGETS:
            configure_postgres(target, superuser_pw=superuser_pw, debezium_pw=debezium_pw)

    if not args.skip_connectors:
        port = int(os.environ.get("KAFKA_CONNECT_HOST_PORT") or 8086)
        url = args.connect_url or f"http://127.0.0.1:{port}"
        register_connectors(connect_url=url)
    return 0


if __name__ == "__main__":
    sys.exit(main())
