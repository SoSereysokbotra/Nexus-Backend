"""Helpers shared by the M6 chaos tests (spec §10.2, §14).

Every Compose call is pinned to the disposable project ``edl-chaos`` and passes ``-p edl-chaos``.
Nothing here touches another Compose project, prunes Docker or prints ``.env`` values.
"""

from __future__ import annotations

import hashlib
import io
import json
import os
import re
import socket
import subprocess
import sys
import time
from collections.abc import Callable, Iterable, Sequence
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import pyarrow.parquet as pq

REPO_ROOT = Path(__file__).resolve().parents[2]
CHAOS_PROJECT = "edl-chaos"
COMPOSE_FILES = ("-f", "docker-compose.yml", "-f", "infrastructure/compose/chaos.yml")
GROUP1_PROFILES = ("--profile", "sources", "--profile", "apps", "--profile", "lake", "--profile", "monitoring")
CHAOS_S3_HOST_PORT = os.environ.get("EDL_CHAOS_S3_HOST_PORT", "19000")
EVIDENCE_DIR = REPO_ROOT / "docs" / "runbooks" / "evidence" / "m6-group1"
MEMORY_LIMIT_BYTES = int(5.8 * 1024**3)

# Host ports the Group 1 stack uses. S3 is moved off 9000 so a different local project
# (khmercraft uses 9000 here) can never be mistaken for, or hit by, the chaos stack.
REQUIRED_PORT_VARS: dict[str, int] = {
    "CRM_DB_HOST_PORT": 5433,
    "POLICY_DB_HOST_PORT": 5434,
    "PAYMENT_DB_HOST_PORT": 5435,
    "PLATFORM_DB_HOST_PORT": 5436,
    "CLAIMS_DB_HOST_PORT": 27017,
    "CUSTOMER_SERVICE_HOST_PORT": 8081,
    "POLICY_SERVICE_HOST_PORT": 8082,
    "PAYMENT_SERVICE_HOST_PORT": 8083,
    "CLAIMS_SERVICE_HOST_PORT": 8084,
    "GRAFANA_HOST_PORT": 3001,
    "PROMETHEUS_HOST_PORT": 9090,
    "ALERTMANAGER_HOST_PORT": 9093,
}


# Group 2a (F2, F4, F6, F7): only the services the payments stream needs, not whole profiles.
GROUP2A_PROFILES = tuple(
    arg
    for name in ("lake", "catalog", "apps", "streaming", "streaming-jobs", "spark", "monitoring")
    for arg in ("--profile", name)
)
GROUP2A_SERVICES = (
    "seaweedfs",
    "platform-meta-db",
    "metastore-db",
    "hive-metastore",
    "payment-db",
    "payment-service",
    "kafka",
    "kafka-connect",
    "prometheus",
    "alertmanager",
    "pushgateway",
    "kafka-exporter",
)
GROUP2A_PORT_VARS: dict[str, int] = {
    "PAYMENT_DB_HOST_PORT": 5435,
    "PLATFORM_DB_HOST_PORT": 5436,
    "PAYMENT_SERVICE_HOST_PORT": 8083,
    "HIVE_METASTORE_HOST_PORT": 9083,
    "KAFKA_HOST_PORT": 9092,
    "KAFKA_CONNECT_HOST_PORT": 8086,
    "PROMETHEUS_HOST_PORT": 9090,
    "ALERTMANAGER_HOST_PORT": 9093,
}


# Group 2b F3 (retained WAL): the Group 2a stack plus the payment_db exporter behind
# ReplicationSlotWALHigh. Same profiles; the exporter publishes no host port.
GROUP2B_WAL_SERVICES = (*GROUP2A_SERVICES, "postgres-exporter-payment")

# Group 2b F12 (policy outbox): the policy service and its outbox stream instead of payments.
GROUP2B_OUTBOX_SERVICES = (
    "seaweedfs",
    "platform-meta-db",
    "metastore-db",
    "hive-metastore",
    "policy-db",
    "policy-service",
    "kafka",
    "kafka-connect",
    "prometheus",
    "alertmanager",
    "pushgateway",
    "kafka-exporter",
)
GROUP2B_OUTBOX_PORT_VARS: dict[str, int] = {
    "POLICY_DB_HOST_PORT": 5434,
    "PLATFORM_DB_HOST_PORT": 5436,
    "POLICY_SERVICE_HOST_PORT": 8082,
    "HIVE_METASTORE_HOST_PORT": 9083,
    "KAFKA_HOST_PORT": 9092,
    "KAFKA_CONNECT_HOST_PORT": 8086,
    "PROMETHEUS_HOST_PORT": 9090,
    "ALERTMANAGER_HOST_PORT": 9093,
}


# Group 3 (F5, F8, F10): the batch path. The sources and their services seed the data; the
# extractor runs on the host; Silver and Gold run as one-shot Spark jobs (no Spark cluster).
GROUP3_PROFILES = tuple(
    arg for name in ("sources", "apps", "lake", "catalog", "spark", "monitoring") for arg in ("--profile", name)
)
GROUP3_SERVICES = (
    "crm-db",
    "policy-db",
    "payment-db",
    "claims-db",
    "customer-service",
    "policy-service",
    "payment-service",
    "claims-service",
    "seaweedfs",
    "platform-meta-db",
    "metastore-db",
    "hive-metastore",
    "prometheus",
    "alertmanager",
    "pushgateway",
)
# Not needed once the data is seeded and extracted: stopped to keep memory for Spark.
GROUP3_SEED_ONLY = ("customer-service", "payment-service", "claims-service", "claims-db", "payment-db", "crm-db")
GROUP3_PORT_VARS: dict[str, int] = {
    **{name: port for name, port in REQUIRED_PORT_VARS.items() if name != "GRAFANA_HOST_PORT"},
    "HIVE_METASTORE_HOST_PORT": 9083,
    "PUSHGATEWAY_HOST_PORT": 9091,
}


# Group 4 F13 (Data API without Trino): the Group 3 batch stack, then Trino and the Data API.
GROUP4_DATA_API_PROFILES = (*GROUP3_PROFILES, "--profile", "query")
GROUP4_DATA_API_PORT_VARS: dict[str, int] = {
    **GROUP3_PORT_VARS,
    "TRINO_HOST_PORT": 8085,
    "DATA_API_HOST_PORT": 8080,
}

# Group 4 F9 (storage near capacity): SeaweedFS on a bounded 256 MiB tmpfs (chaos-storage.yml),
# one source to extract from, and monitoring for StorageHigh.
GROUP4_STORAGE_PROFILES = tuple(
    arg for name in ("sources", "apps", "lake", "monitoring") for arg in ("--profile", name)
)
GROUP4_STORAGE_SERVICES = (
    "crm-db",
    "customer-service",
    "seaweedfs",
    "platform-meta-db",
    "prometheus",
    "alertmanager",
    "pushgateway",
)
GROUP4_STORAGE_PORT_VARS: dict[str, int] = {
    "CRM_DB_HOST_PORT": 5433,
    "CUSTOMER_SERVICE_HOST_PORT": 8081,
    "PLATFORM_DB_HOST_PORT": 5436,
    "PROMETHEUS_HOST_PORT": 9090,
    "ALERTMANAGER_HOST_PORT": 9093,
    "PUSHGATEWAY_HOST_PORT": 9091,
}
STORAGE_COMPOSE_FILE = "infrastructure/compose/chaos-storage.yml"
# A group may add one more override file through this variable; only chaos files are accepted.
EXTRA_COMPOSE_VAR = "EDL_CHAOS_COMPOSE_EXTRA"


class ChaosConfigError(RuntimeError):
    """A safety rule would be broken; the chaos run stops."""


def load_environment() -> dict[str, str]:
    """The environment for chaos subprocesses: .env values, real environment wins, plus overrides."""
    from dotenv import dotenv_values

    env = {key: value for key, value in dotenv_values(REPO_ROOT / ".env").items() if value is not None}
    env.update(os.environ)
    env["COMPOSE_PROJECT_NAME"] = CHAOS_PROJECT
    env["S3_HOST_PORT"] = CHAOS_S3_HOST_PORT
    env["S3_ENDPOINT_HOST"] = f"http://127.0.0.1:{CHAOS_S3_HOST_PORT}"
    return env


def required_ports(env: dict[str, str], port_vars: dict[str, int] | None = None) -> dict[int, str]:
    port_vars = REQUIRED_PORT_VARS if port_vars is None else port_vars
    ports = {int(env.get(name, str(default))): name for name, default in port_vars.items()}
    ports[int(CHAOS_S3_HOST_PORT)] = "S3_HOST_PORT (chaos)"
    return ports


def _docker(args: Sequence[str], *, timeout: int = 60) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["docker", *args], capture_output=True, text=True, timeout=timeout, check=False)


def compose(
    *args: str,
    profiles: Iterable[str] = (),
    env: dict[str, str] | None = None,
    timeout: int = 300,
    check: bool = True,
    input_text: str | None = None,
) -> subprocess.CompletedProcess[str]:
    """Run one Compose command against edl-chaos only (always -p edl-chaos)."""
    env = env or load_environment()
    files = list(COMPOSE_FILES)
    extra = env.get(EXTRA_COMPOSE_VAR, "")
    if extra:
        if not (extra.startswith("infrastructure/compose/chaos") and extra.endswith(".yml")):
            raise ChaosConfigError(f"{EXTRA_COMPOSE_VAR} may name a chaos override file only, not {extra!r}")
        files += ["-f", extra]
    command = ["docker", "compose", "-p", CHAOS_PROJECT, *files, *profiles, *args]
    result = subprocess.run(
        command,
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        encoding="utf-8",  # containers print UTF-8; Windows would decode with its code page
        errors="replace",
        timeout=timeout,
        input=input_text,
    )
    if check and result.returncode != 0:
        raise ChaosConfigError(
            f"docker compose command failed ({result.returncode}): {' '.join(command)}\n"
            f"{result.stdout[-2000:]}\n{result.stderr[-2000:]}"
        )
    return result


def project_containers() -> list[dict[str, str]]:
    """All containers labelled as edl-chaos (name, project label, status, ports)."""
    result = _docker(
        [
            "ps",
            "-a",
            "--filter",
            f"label=com.docker.compose.project={CHAOS_PROJECT}",
            "--format",
            '{{.Names}}\t{{.Label "com.docker.compose.project"}}\t{{.Status}}\t{{.Ports}}',
        ]
    )
    if result.returncode != 0:
        raise ChaosConfigError(f"docker ps failed: {result.stderr.strip()}")
    containers: list[dict[str, str]] = []
    for line in result.stdout.splitlines():
        if not line.strip():
            continue
        parts = line.split("\t")
        if len(parts) < 4:
            continue
        name, project, status, ports = parts[0], parts[1], parts[2], parts[3]
        if project != CHAOS_PROJECT:
            raise ChaosConfigError(f"container {name} has label {project!r}, expected {CHAOS_PROJECT!r}")
        containers.append({"name": name, "project": project, "status": status, "ports": ports})
    return containers


def _is_service_container(name: str, service: str) -> bool:
    """``edl-chaos-<service>-<n>`` exactly: ``kafka`` must not match ``kafka-connect-1``."""
    return re.fullmatch(rf"{re.escape(CHAOS_PROJECT)}-{re.escape(service)}-\d+", name) is not None


def container_for_service(service: str) -> str:
    """The container name of one edl-chaos service."""
    names = [c["name"] for c in project_containers() if _is_service_container(c["name"], service)]
    if len(names) != 1:
        raise ChaosConfigError(f"expected one edl-chaos container for {service!r}, found {names}")
    return names[0]


def service_running(service: str) -> bool:
    return any(_is_service_container(c["name"], service) and c["status"].startswith("Up") for c in project_containers())


def _published_by_projects() -> dict[int, set[str]]:
    """Host ports published by running containers, keyed by port -> Compose projects."""
    result = _docker(
        ["ps", "--format", '{{.Label "com.docker.compose.project"}}\t{{.Ports}}'],
    )
    if result.returncode != 0:
        raise ChaosConfigError(f"docker ps failed: {result.stderr.strip()}")
    published: dict[int, set[str]] = {}
    for line in result.stdout.splitlines():
        if not line.strip():
            continue
        project, _, ports = line.partition("\t")
        for mapping in ports.split(","):
            left = mapping.strip().split("->")[0]
            host = left.rsplit(":", 1)[-1]
            if host.isdigit():
                published.setdefault(int(host), set()).add(project or "<none>")
    return published


def _port_open(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.5)
        return sock.connect_ex(("127.0.0.1", port)) == 0


def check_ports(env: dict[str, str], port_vars: dict[str, int] | None = None) -> None:
    """Refuse to start if another project, or any other process, holds a required host port."""
    ports = required_ports(env, port_vars)
    published = _published_by_projects()
    conflicts: list[str] = []
    for port, label in sorted(ports.items()):
        owners = published.get(port, set()) - {CHAOS_PROJECT}
        if owners:
            conflicts.append(f"{port} ({label}) is published by project(s) {sorted(owners)}")
        elif port not in published and _port_open(port):
            conflicts.append(f"{port} ({label}) is already in use on the host")
    if conflicts:
        raise ChaosConfigError("refusing to run: required host port conflict:\n- " + "\n- ".join(conflicts))


def project_memory_bytes() -> int:
    """Current memory use of all edl-chaos containers (from docker stats)."""
    names = {c["name"] for c in project_containers()}
    if not names:
        return 0
    result = _docker(["stats", "--no-stream", "--format", "{{.Name}}\t{{.MemUsage}}"], timeout=60)
    if result.returncode != 0:
        raise ChaosConfigError(f"docker stats failed: {result.stderr.strip()}")
    total = 0
    for line in result.stdout.splitlines():
        name, _, usage = line.partition("\t")
        if name not in names:
            continue
        amount = usage.split("/")[0].strip()
        total += _parse_size(amount)
    return total


STOP_ABOVE_BYTES = int(5.5 * 1024**3)


def check_memory(stage: str) -> int:
    """Print the edl-chaos memory use; stop the run above 5.5 GiB (the VM limit is 5.8 GiB)."""
    memory = project_memory_bytes()
    print(f"[chaos] {stage}: edl-chaos memory in use {memory / 1024**3:.2f} GiB (stop above 5.5 GiB)")
    if memory > STOP_ABOVE_BYTES:
        raise ChaosConfigError(f"edl-chaos memory use {memory / 1024**3:.2f} GiB is above 5.5 GiB at {stage}")
    return memory


def _parse_size(text: str) -> int:
    units = {"b": 1, "kb": 1000, "kib": 1024, "mb": 1000**2, "mib": 1024**2, "gb": 1000**3, "gib": 1024**3}
    for unit, factor in sorted(units.items(), key=lambda item: -len(item[0])):
        if text.lower().endswith(unit):
            return int(float(text[: -len(unit)].strip()) * factor)
    return 0


def run_host(
    args: Sequence[str],
    *,
    env: dict[str, str],
    timeout: int = 300,
    check: bool = True,
) -> subprocess.CompletedProcess[str]:
    result = subprocess.run(
        list(args), cwd=REPO_ROOT, env=env, capture_output=True, text=True, timeout=timeout, check=False
    )
    if check and result.returncode != 0:
        raise ChaosConfigError(
            f"host command failed ({result.returncode}): {' '.join(args)}\n"
            f"{result.stdout[-2000:]}\n{result.stderr[-2000:]}"
        )
    return result


def wait_until(
    predicate: Callable[[], Any],
    *,
    timeout: float,
    interval: float = 2.0,
    message: str = "condition not reached",
) -> Any:
    """Poll a condition with a bounded timeout; returns its truthy value."""
    deadline = time.monotonic() + timeout
    last_error: Exception | None = None
    while True:
        try:
            value = predicate()
            if value:
                return value
        except Exception as exc:  # noqa: BLE001 - keep polling until the deadline
            last_error = exc
        if time.monotonic() >= deadline:
            detail = f" (last error: {type(last_error).__name__}: {last_error})" if last_error else ""
            raise AssertionError(f"timeout after {timeout:.0f}s: {message}{detail}")
        time.sleep(interval)


def prometheus_url(env: dict[str, str]) -> str:
    return f"http://127.0.0.1:{env.get('PROMETHEUS_HOST_PORT', '9090')}"


def prometheus_query(env: dict[str, str], query: str) -> list[dict[str, Any]]:
    response = httpx.get(f"{prometheus_url(env)}/api/v1/query", params={"query": query}, timeout=10)
    response.raise_for_status()
    return response.json()["data"]["result"]


def prometheus_alerts(env: dict[str, str]) -> list[dict[str, Any]]:
    response = httpx.get(f"{prometheus_url(env)}/api/v1/alerts", timeout=10)
    response.raise_for_status()
    return response.json()["data"]["alerts"]


def find_firing_alert(env: dict[str, str], name: str, labels: dict[str, str] | None = None) -> dict[str, Any] | None:
    for alert in prometheus_alerts(env):
        if alert.get("state") != "firing":
            continue
        alert_labels = alert.get("labels", {})
        if alert_labels.get("alertname") != name:
            continue
        if labels and any(alert_labels.get(key) != value for key, value in labels.items()):
            continue
        return alert
    return None


def wait_for_firing_alert(
    env: dict[str, str], name: str, labels: dict[str, str] | None = None, *, timeout: float
) -> dict[str, Any]:
    return wait_until(
        lambda: find_firing_alert(env, name, labels),
        timeout=timeout,
        interval=5,
        message=f"alert {name} {labels or ''} did not fire",
    )


def alert_evidence_text(alert: dict[str, Any], *, context: str) -> str:
    """Plain text evidence with alert name, labels and active time (no secrets)."""
    return (
        f"captured_at_utc: {datetime.now(UTC).isoformat(timespec='seconds')}\n"
        f"alert_name: {alert['labels'].get('alertname')}\n"
        f"state: {alert.get('state')}\n"
        f"active_at: {alert.get('activeAt')}\n"
        f"value: {alert.get('value')}\n"
        f"labels: {json.dumps(alert.get('labels', {}), sort_keys=True)}\n"
        f"context: {context}\n"
    )


def write_evidence(filename: str, text: str) -> Path:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    path = EVIDENCE_DIR / filename
    path.write_text(text, encoding="utf-8")
    return path


def service_up(env: dict[str, str], service: str) -> bool:
    result = prometheus_query(env, f'up{{job="spring-boot", service="{service}"}}')
    return any(float(sample["value"][1]) == 1.0 for sample in result)


# ------------------------------------------------------------------ data checksums


def _normalize(value: Any) -> Any:
    if isinstance(value, datetime):
        return value.astimezone(UTC).isoformat(timespec="microseconds")
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, Decimal):
        return format(value, "f")
    return value


def rows_checksum(rows: Iterable[Sequence[Any]]) -> str:
    payload = json.dumps([[_normalize(value) for value in row] for row in rows], separators=(",", ":"), default=str)
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def postgres_table_state(
    table: str,
    columns: Sequence[str],
    order_by: Sequence[str],
    *,
    source_prefix: str = "crm",
    dbname: str = "crm_db",
    default_port: int = 5433,
    watermark_column: str | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
) -> tuple[int, str, list[tuple[Any, ...]]]:
    """Row count, content checksum and rows of one PostgreSQL source table (whole table or window)."""
    env = load_environment()
    password = env[f"{source_prefix.upper()}_DB_APP_PASSWORD"]
    port = int(env.get(f"{source_prefix.upper()}_DB_HOST_PORT", str(default_port)))
    import psycopg

    sql = f"SELECT {', '.join(columns)} FROM {table}"
    params: list[Any] = []
    if watermark_column and window_start is not None and window_end is not None:
        sql += f" WHERE {watermark_column} >= %s AND {watermark_column} < %s"
        params = [window_start, window_end]
    sql += f" ORDER BY {', '.join(order_by)}"
    with psycopg.connect(
        host="127.0.0.1",
        port=port,
        dbname=dbname,
        user=f"{source_prefix}_app",
        password=password,
        autocommit=True,
        connect_timeout=5,
    ) as conn:
        rows = conn.execute(sql, params).fetchall()
    return len(rows), rows_checksum(rows), rows


def _bronze_columns(contract: Any) -> list[str]:
    from ingestion.contracts import RAW_DOCUMENT_COLUMN

    names = [column.name for column in contract.bronze_columns]
    if contract.is_document:
        names.append(RAW_DOCUMENT_COLUMN)
    return names


def bronze_rows(contract_name: str, files: Sequence[str]) -> list[dict[str, Any]]:
    """Read the Bronze columns of a batch (promoted columns and _raw_document for documents)."""
    from ingestion import contracts, sources
    from ingestion.objectstore import S3ObjectStore

    sources.load_env()
    contract = contracts.load(contract_name)
    columns = _bronze_columns(contract)
    store = S3ObjectStore.bronze_from_env()
    rows: list[dict[str, Any]] = []
    for key in files:
        table = pq.read_table(io.BytesIO(store.get(key)))
        for row in table.select(columns).to_pylist():
            rows.append(row)
    rows.sort(key=lambda row: tuple(row[name] for name in contract.primary_key))
    return rows


def bronze_checksum(contract_name: str, files: Sequence[str]) -> tuple[int, str]:
    from ingestion import contracts

    contract = contracts.load(contract_name)
    rows = bronze_rows(contract_name, files)
    columns = _bronze_columns(contract)
    return len(rows), rows_checksum([[row[name] for name in columns] for row in rows])


def run_extraction(env: dict[str, str], contract: str, *, timeout: int = 420) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-m", "ingestion.extract", contract],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
