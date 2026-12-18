"""Create or update the ``monitor`` Postgres role used by postgres_exporter (spec §12.1, §13).

New volumes get the role from infrastructure/postgres/init/01-roles.sh. This script is the
idempotent path for volumes created in earlier milestones:

    uv run python scripts/init_monitoring_roles.py

It connects to the two CDC databases (policy_db, payment_db) on their host ports as the
superuser and ensures the role can log in with the password from ``.env`` and read the
statistics views (predefined role ``pg_monitor``). It never grants write access.
"""

from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass
from pathlib import Path

import psycopg
from dotenv import load_dotenv
from psycopg import sql

REPO_ROOT = Path(__file__).resolve().parents[1]
ROLE = "monitor"


@dataclass(frozen=True)
class MonitorTarget:
    dbname: str
    port_env: str
    default_port: int
    password_env: str


TARGETS = (
    MonitorTarget("policy_db", "POLICY_DB_HOST_PORT", 5434, "POLICY_DB_MONITOR_PASSWORD"),
    MonitorTarget("payment_db", "PAYMENT_DB_HOST_PORT", 5435, "PAYMENT_DB_MONITOR_PASSWORD"),
)


def _require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise RuntimeError(f"{name} is not set in environment or .env")
    return value


def configure_postgres(target: MonitorTarget, *, superuser_pw: str, monitor_pw: str) -> None:
    """Create/update the monitor role and grant read-only statistics access."""
    port = int(os.environ.get(target.port_env) or target.default_port)
    with psycopg.connect(
        host="127.0.0.1",
        port=port,
        dbname=target.dbname,
        user="postgres",
        password=superuser_pw,
        autocommit=True,
    ) as conn:
        exists = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (ROLE,)).fetchone() is not None
        if not exists:
            conn.execute(
                sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(sql.Identifier(ROLE), sql.Literal(monitor_pw))
            )
        else:
            conn.execute(
                sql.SQL("ALTER ROLE {} LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD {}").format(
                    sql.Identifier(ROLE), sql.Literal(monitor_pw)
                )
            )
        conn.execute(sql.SQL("GRANT pg_monitor TO {}").format(sql.Identifier(ROLE)))
        conn.execute(
            sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(sql.Identifier(target.dbname), sql.Identifier(ROLE))
        )
        conn.execute(sql.SQL("ALTER ROLE {} SET default_transaction_read_only = on").format(sql.Identifier(ROLE)))
    print(f"postgres {target.dbname}: role {ROLE} ready (pg_monitor, read-only)")


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Create or update the read-only monitor role in policy_db and payment_db."
    )
    parser.parse_args(argv)

    load_dotenv(REPO_ROOT / ".env")
    superuser_pw = _require_env("POSTGRES_SUPERUSER_PASSWORD")
    for target in TARGETS:
        configure_postgres(
            target,
            superuser_pw=superuser_pw,
            monitor_pw=_require_env(target.password_env),
        )
    return 0


if __name__ == "__main__":
    sys.exit(main())
