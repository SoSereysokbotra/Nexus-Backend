"""Helpers for the M6 Group 3 chaos tests: extraction, Silver, Gold and their bookkeeping.

Spec §5.1, §7, §8.5, §10.2, §11. Every Compose call goes through :func:`chaos_support.compose`,
so it is pinned to ``-p edl-chaos``. Spark jobs run in throwaway ``spark`` containers in local
mode (``--no-deps``, ``SPARK_MASTER=local[2]``) with the BATCH storage role, as Airflow's tasks do.
"""

from __future__ import annotations

import json
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from chaos_support import (
    REPO_ROOT,
    ChaosConfigError,
    compose,
    postgres_table_state,
    rows_checksum,
)
from stream_support import _norm, last_json_line

# Local mode, no cluster: the driver does all the work, so it gets 1 GB (container limit 1.5 GB).
SPARK_BATCH = ("run", "--rm", "--no-deps", "-e", "SPARK_MASTER=local[2]", "-e", "SPARK_DRIVER_MEMORY=1g")
POLICY_COLUMNS = (
    "policy_id",
    "policy_number",
    "customer_id",
    "policy_type",
    "premium_amount",
    "billing_frequency",
    "start_date",
    "end_date",
    "status",
    "created_at",
    "updated_at",
    "deleted_at",
)


def host_env(env: dict[str, str]) -> dict[str, str]:
    """The chaos env plus the edl-chaos Pushgateway, published on localhost by chaos.yml."""
    return {**env, "PUSHGATEWAY_URL": f"http://127.0.0.1:{env.get('PUSHGATEWAY_HOST_PORT', '9091')}"}


def extract(env: dict[str, str], contract: str, *, timeout: int = 600) -> tuple[int, dict[str, Any]]:
    """Run the batch extractor on the host for one contract: (exit code, its result JSON)."""
    result = subprocess.run(
        [sys.executable, "-m", "ingestion.extract", contract],
        cwd=REPO_ROOT,
        env=host_env(env),
        capture_output=True,
        text=True,
        timeout=timeout,
        check=False,
    )
    try:
        return result.returncode, last_json_line(result.stdout)
    except ChaosConfigError as exc:
        raise ChaosConfigError(f"extract {contract}: no result ({result.returncode}): {result.stderr[-1500:]}") from exc


def spark_args(role: str = "BATCH", mounts: Sequence[tuple[str, str]] = ()) -> list[str]:
    args = [*SPARK_BATCH, "-e", f"SPARK_STORAGE_ROLE={role}"]
    for host_path, container_path in mounts:
        args += ["-v", f"{host_path}:{container_path}:ro"]
    return args


def spark_job(
    env: dict[str, str],
    profiles: Sequence[str],
    script: str,
    *args: str,
    mounts: Sequence[tuple[str, str]] = (),
    timeout: int = 900,
) -> tuple[int, list[dict[str, Any]], str]:
    """Run one Spark batch script; (exit code, every JSON line it printed, stderr tail)."""
    result = compose(
        *spark_args(mounts=mounts), "spark", script, *args, profiles=profiles, env=env, timeout=timeout, check=False
    )
    lines = []
    for line in result.stdout.splitlines():
        line = line.strip()
        if line.startswith("{") and line.endswith("}"):
            try:
                lines.append(json.loads(line))
            except ValueError:
                continue
    return result.returncode, lines, result.stderr[-3000:]


def silver_build(
    env: dict[str, str], profiles: Sequence[str], tables: str, *, full: bool = False, mounts=()
) -> tuple[int, list[dict[str, Any]], str]:
    args = ["--tables", tables, *(["--full"] if full else [])]
    return spark_job(env, profiles, "/opt/edl/processing/silver/build.py", *args, mounts=mounts)


def gold_build(env: dict[str, str], profiles: Sequence[str], dataset: str) -> tuple[int, list[dict[str, Any]], str]:
    return spark_job(env, profiles, "/opt/edl/processing/gold/build.py", "--dataset", dataset)


def start_detached(env: dict[str, str], profiles: Sequence[str], script: str, *args: str) -> str:
    """Start a Spark batch script in the background; returns its container name."""
    result = compose("run", "-d", *spark_args()[1:], "spark", script, *args, profiles=profiles, env=env, timeout=120)
    container_id = result.stdout.strip().splitlines()[-1].strip() if result.stdout.strip() else ""
    inspected = subprocess.run(
        ["docker", "inspect", "--format", "{{.Name}}", container_id],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )
    name = inspected.stdout.strip().lstrip("/")
    if inspected.returncode != 0 or not name.startswith("edl-chaos-"):
        raise ChaosConfigError(f"unexpected detached container {container_id!r} ({name!r}): {result.stderr[-500:]}")
    return name


def kill_container(name: str) -> None:
    """SIGKILL one edl-chaos container (the name is checked first)."""
    if not name.startswith("edl-chaos-"):
        raise ChaosConfigError(f"refusing to kill {name!r}: not an edl-chaos container")
    subprocess.run(["docker", "kill", name], capture_output=True, text=True, timeout=60, check=True)


def remove_container(name: str) -> None:
    if name.startswith("edl-chaos-"):
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, text=True, timeout=60, check=False)


def state(env: dict[str, str], profiles: Sequence[str], *, silver: str = "", gold: str = "") -> dict[str, Any]:
    """Silver and Gold state read by Spark (tests/chaos/batch_checks.py)."""
    code, lines, err = spark_job(
        env, profiles, "/opt/edl/tests/chaos/batch_checks.py", "status", "--silver", silver, "--gold", gold
    )
    if code != 0 or not lines:
        raise ChaosConfigError(f"batch_checks failed ({code}): {err}")
    return lines[-1]


# ------------------------------------------------------------------ platform_meta


def _meta():
    from ingestion import sources
    from ingestion.metadata.store import MetadataStore

    sources.load_env()
    return MetadataStore()


def silver_runs(entity: str) -> list[dict[str, Any]]:
    """Every Silver run of one entity (e.g. ``policy.policies``), oldest first."""
    with _meta() as meta:
        rows = meta._conn.execute(
            "SELECT run_id, status, full_rebuild, rows_upserted, rows_quarantined, started_at, error "
            "FROM silver_runs WHERE entity = %s ORDER BY started_at",
            (entity,),
        ).fetchall()
    keys = ("run_id", "status", "full_rebuild", "rows_upserted", "rows_quarantined", "started_at", "error")
    return [dict(zip(keys, row, strict=True)) for row in rows]


def pending_batches(system: str, entity: str) -> list[str]:
    with _meta() as meta:
        return [batch.batch_id for batch in meta.pending_batches(system, entity)]


def batches(system: str, entity: str) -> list[dict[str, Any]]:
    """Every extraction batch of one entity with its status and rows, oldest first."""
    with _meta() as meta:
        rows = meta._conn.execute(
            "SELECT batch_id, status, row_count, window_start, window_end, error FROM batch_runs "
            "WHERE source_system = %s AND source_entity = %s ORDER BY window_start, started_at",
            (system, entity),
        ).fetchall()
    keys = ("batch_id", "status", "row_count", "window_start", "window_end", "error")
    return [dict(zip(keys, row, strict=True)) for row in rows]


def watermark(system: str, entity: str):
    with _meta() as meta:
        return meta.watermark(system, entity)


# ------------------------------------------------------------------ policies: source vs Silver


def source_policies() -> tuple[int, list[list[Any]]]:
    count, _, rows = postgres_table_state(
        "policies", POLICY_COLUMNS, ["policy_id"], source_prefix="policy", dbname="policy_db", default_port=5434
    )
    return count, [[_norm(value) for value in row] for row in rows]


def compare_policies(silver_state: dict[str, Any]) -> dict[str, Any]:
    """Source policies vs Silver policies: counts, checksums and differing ids."""
    if list(silver_state["columns"]) != list(POLICY_COLUMNS):
        raise ChaosConfigError(f"unexpected Silver policies columns {silver_state['columns']}")
    count, rows = source_policies()
    source = {row[0]: row for row in rows}
    silver = {row[0]: row for row in silver_state["rows"]}
    differing = sorted(pid for pid in source.keys() & silver.keys() if source[pid] != silver[pid])
    missing = sorted(source.keys() - silver.keys())
    # A source row that failed DQ is in quarantine, not in Silver (§8.4): only others are lost.
    quarantined = set(silver_state.get("quarantine_open_keys", []))
    lost = [pid for pid in missing if str(pid) not in quarantined]
    loaded = sorted(source.keys() & silver.keys())
    return {
        "source_count": count,
        "silver_count": silver_state["count"],
        "missing_count": len(missing),
        "missing_not_quarantined": lost[:20],
        "source_checksum_of_loaded": rows_checksum([source[k] for k in loaded]),
        "silver_checksum": rows_checksum([silver[k] for k in sorted(silver)]),
        "missing_in_silver": missing[:20],
        "extra_in_silver": sorted(silver.keys() - source.keys())[:20],
        "differing": differing[:20],
        "example": None if not differing else {"source": source[differing[0]], "silver": silver[differing[0]]},
        "duplicate_ids_in_silver": silver_state["count"] - len(silver),
    }


def policy_superuser(env: dict[str, str]):
    import psycopg

    return psycopg.connect(
        host="127.0.0.1",
        port=int(env.get("POLICY_DB_HOST_PORT", "5434")),
        dbname="policy_db",
        user="postgres",
        password=env["POSTGRES_SUPERUSER_PASSWORD"],
        autocommit=True,
        connect_timeout=5,
    )


# ------------------------------------------------------------------ a bad deploy (F10)


def bad_policies_specs(directory: Path) -> Path:
    """A copy of specs.py whose policies step lower-cases status: a plausible bad deploy."""
    source = (REPO_ROOT / "processing" / "silver" / "specs.py").read_text(encoding="utf-8")
    start = source.index("def policies(")
    good = 'F.upper(F.trim("status")).alias("status")'
    position = source.index(good, start)
    bad = source[:position] + 'F.lower(F.trim("status")).alias("status")' + source[position + len(good) :]
    path = directory / "specs.py"
    path.write_text(bad, encoding="utf-8")
    return path
