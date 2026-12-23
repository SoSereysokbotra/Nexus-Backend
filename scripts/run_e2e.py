"""Run the end-to-end suite (spec §14) in its own Compose project, starting from empty volumes.

The script builds the lake the way the README quick start does: seed the sources, extract to
Bronze, build Silver and Gold. Then it runs pytest on what the spec asks of the E2E suite:

* ``tests/integration/gold``: every Gold dataset reconciled with an oracle that queries the
  source databases directly, to the cent and to the row;
* ``tests/integration/processing/test_defect_manifest.py``: the DQ results against the
  generator's defect manifest;
* ``tests/e2e``: the Data API on a fresh cache (``/360`` p95 cold and warm, no personal data
  for the ``analyst`` role, every ``/360`` read in the audit log; §7.6), every Gold table read
  through Hive equal to Trino (ADR-027), then Silver and Gold
  rebuilt over the same data, with row counts and content checksums unchanged (§10.1), then
  Superset after a fresh start (the example dashboard, its totals against Gold, what the
  ``analyst`` login may not do, the ``superset`` Trino user);
* ``tests/integration/data_api``: every Data API answer against the contract.

    uv run scripts/run_e2e.py                    # project edl-e2e, removed at the end
    uv run scripts/run_e2e.py --s3-port 19000    # when another program holds port 9000
    uv run scripts/run_e2e.py --keep             # leave the stack up afterwards

The project and its volumes are removed at the end (``down -v``). That is why the project
name must start with ``edl-e2e``: the script never touches the everyday ``edl`` project. It
also refuses to start if the project already has containers, or if a host port it needs is
taken. Each Spark job runs in local mode in a throwaway container, without the standalone
cluster, so the whole run fits in a 6 GiB Docker VM. The source databases stay up to the end,
because the reconciliation reads them.

Needs ``.env`` and the generated storage identities and Metastore config
(``scripts/init_storage_identities.py``, ``scripts/init_metastore_config.py``).
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
PROJECT_PREFIX = "edl-e2e"
PROFILES = ("lake", "apps", "sources", "catalog", "spark", "query", "bi", "hive")
SPARK_PROFILES = ("spark", "catalog", "lake")
APP_SERVICES = ("customer-service", "policy-service", "payment-service", "claims-service")
QUERY_SERVICES = ("metastore-db", "hive-metastore", "trino")
# A throwaway Spark container in local mode: no cluster, no dependent services started.
SPARK_RUN = ("run", "--rm", "--no-deps", "-e", "SPARK_MASTER=local[2]", "-e", "SPARK_DRIVER_MEMORY=1g", "spark")
TESTS = (
    "tests/integration/gold",
    "tests/integration/processing/test_defect_manifest.py",
    "tests/e2e",
    "tests/integration/data_api",
)
STOP_ABOVE_GIB = 5.5  # the Docker VM of the reference laptop has 5.8 GiB
REQUIRED_FILES = (
    "infrastructure/storage/seaweedfs/generated/s3.json",
    ".env",
)


class E2EError(RuntimeError):
    pass


class Run:
    def __init__(self, project: str, env: dict[str, str], max_memory_gib: float) -> None:
        self.project = project
        self.env = env
        self.max_memory_gib = max_memory_gib
        self.started = time.monotonic()

    def say(self, message: str) -> None:
        elapsed = time.monotonic() - self.started
        print(f"[e2e {elapsed / 60:5.1f} min] {message}", flush=True)

    def compose(self, *args: str, profiles: tuple[str, ...] = PROFILES, check: bool = True, capture: bool = False):
        flags = [arg for name in profiles for arg in ("--profile", name)]
        command = ["docker", "compose", "-p", self.project, *flags, *args]
        result = subprocess.run(
            command,
            cwd=REPO_ROOT,
            env=self.env,
            text=True,
            encoding="utf-8",
            errors="replace",
            capture_output=capture,
            check=False,
        )
        if check and result.returncode != 0:
            raise E2EError(f"failed ({result.returncode}): {' '.join(command)}")
        return result

    def host(self, *args: str) -> None:
        command = [sys.executable, *args]
        if subprocess.run(command, cwd=REPO_ROOT, env=self.env, check=False).returncode != 0:
            raise E2EError(f"failed: {' '.join(args)}")

    def spark(self, script: str, *args: str) -> None:
        self.compose(*SPARK_RUN, f"/opt/edl/{script}", *args, profiles=SPARK_PROFILES)

    def containers(self, *, running_only: bool = False) -> list[str]:
        result = self.compose("ps", "-q", *(() if running_only else ("-a",)), capture=True)
        return [line for line in result.stdout.split() if line]

    def memory(self, stage: str) -> None:
        ids = self.containers(running_only=True)
        if not ids:
            return
        result = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", *ids],
            capture_output=True,
            text=True,
            check=False,
        )
        total = sum(parse_size(line.split("/")[0]) for line in result.stdout.splitlines() if "/" in line)
        self.say(f"{stage}: {self.project} uses {total / 1024**3:.2f} GiB (stop above {self.max_memory_gib} GiB)")
        if total > self.max_memory_gib * 1024**3:
            raise E2EError(f"memory use {total / 1024**3:.2f} GiB is above {self.max_memory_gib} GiB at {stage}")


def parse_size(text: str) -> float:
    text = text.strip()
    units = {"KiB": 1024, "MiB": 1024**2, "GiB": 1024**3, "kB": 1000, "MB": 1000**2, "GB": 1000**3, "B": 1}
    for unit, factor in units.items():
        if text.endswith(unit):
            return float(text[: -len(unit)]) * factor
    return 0.0


def port_in_use(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.5)
        return sock.connect_ex(("127.0.0.1", port)) == 0


def check_start(run: Run) -> None:
    """Refuse to start on a project that is already there, or when a host port is taken."""
    missing = [name for name in REQUIRED_FILES if not (REPO_ROOT / name).is_file()]
    if missing:
        raise E2EError(f"missing {missing}; see the README quick start")
    if run.containers():
        raise E2EError(
            f"project {run.project} already has containers; look at them, then remove them with "
            f"`docker compose -p {run.project} {' '.join(f'--profile {p}' for p in PROFILES)} down -v`"
        )
    config = json.loads(run.compose("config", "--format", "json", capture=True).stdout)
    taken = []
    for name, service in sorted(config.get("services", {}).items()):
        for mapping in service.get("ports", []):
            published = mapping.get("published")
            if published and port_in_use(int(published)):
                taken.append(f"{published} ({name})")
    if taken:
        raise E2EError("host port(s) already in use: " + ", ".join(taken))


def build_lake(run: Run, as_of: str) -> None:
    """Seed, extract, Silver and Gold: the README quick start, in this project."""
    run.say("start the lake, the sources and the services")
    run.compose("up", "-d", "--build", "--wait", profiles=("lake", "apps"))
    run.host("scripts/init_object_store.py")
    run.host("-m", "ingestion.metadata", "migrate")
    run.memory("after start")

    run.say("seed the sources and extract to Bronze")
    run.host("-m", "generator", "seed", "--size", "small")
    run.host("scripts/drop_external_file.py")
    run.host("-m", "ingestion.external", "external.country_region")
    run.host("-m", "ingestion.extract", "--all")
    # Payments are streamed from M4 (§3.3); this lake has no stream, so they are loaded in batch.
    run.host("-m", "ingestion.extract", "payment.payments", "--allow-disabled")

    run.say("stop the services (Bronze has the data), start the Catalog and Trino")
    run.compose("stop", *APP_SERVICES)
    run.compose("up", "-d", "--build", "--wait", *QUERY_SERVICES)
    run.compose("build", "spark", profiles=SPARK_PROFILES)
    run.memory("after Trino")
    run.spark("scripts/init_iceberg.py")

    run.say(f"build Silver and Gold (as of {as_of})")
    run.spark("processing/silver/build.py", "--tables", "all")
    run.spark("processing/silver/build.py", "--tables", "payments", "--allow-disabled")
    run.spark("processing/gold/build.py", "--dataset", "all", "--as-of", as_of)
    run.memory("after Gold")

    run.say("start the Data API (its cache starts empty)")
    run.compose("up", "-d", "--build", "--wait", "data-api-service")
    run.memory("after the Data API")

    run.say("start Superset from an empty metadata database")
    run.compose("up", "-d", "--build", "--wait", "superset")
    run.memory("after Superset")

    run.say("start HiveServer2 over the same catalog")
    run.compose("up", "-d", "--build", "--wait", "hiveserver2")
    run.memory("after HiveServer2")


def run_tests(run: Run) -> int:
    run.say("run the E2E tests")
    # -rP: also print what the passed tests report (the idempotency test lists every table).
    command = [sys.executable, "-m", "pytest", "-rP", "-m", "integration or e2e", *TESTS]
    return subprocess.run(command, cwd=REPO_ROOT, env=run.env, check=False).returncode


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--project", default=PROJECT_PREFIX, help=f"Compose project; must start with {PROJECT_PREFIX}")
    parser.add_argument("--s3-port", type=int, help="host port for the object store, instead of S3_HOST_PORT")
    parser.add_argument("--keep", action="store_true", help="leave the project up at the end")
    parser.add_argument("--max-memory-gib", type=float, default=STOP_ABOVE_GIB)
    args = parser.parse_args()
    if not args.project.startswith(PROJECT_PREFIX):
        parser.error(f"--project must start with {PROJECT_PREFIX}: the run removes the project's volumes")

    as_of = datetime.now(UTC).date().isoformat()
    env = {**os.environ, "COMPOSE_PROJECT_NAME": args.project, "EDL_E2E_PROJECT": args.project}
    env.update({"EDL_E2E_AS_OF": as_of, "EDL_REQUIRE_TRINO": "1", "PYTHONUTF8": "1"})
    if args.s3_port:
        env["S3_HOST_PORT"] = str(args.s3_port)
        env["S3_ENDPOINT_HOST"] = f"http://127.0.0.1:{args.s3_port}"
    run = Run(args.project, env, args.max_memory_gib)

    check_start(run)  # before the try: a refused start must not remove anything
    code = 1
    try:
        build_lake(run, as_of)
        code = run_tests(run)
        run.memory("after the tests")
    except E2EError as error:
        run.say(f"FAILED: {error}")
        run.compose("ps", "-a", check=False)
    finally:
        if args.keep:
            run.say(f"left {args.project} up (--keep)")
        else:
            run.say(f"remove {args.project} and its volumes")
            run.compose("down", "-v", check=False)
    run.say("PASSED" if code == 0 else f"FAILED (exit {code})")
    return code


if __name__ == "__main__":
    sys.exit(main())
