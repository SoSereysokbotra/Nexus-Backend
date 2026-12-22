"""The E2E tests run only inside ``scripts/run_e2e.py`` (spec §14).

They rebuild Silver and Gold, so they refuse any lake but the throwaway one the script
built: the script sets ``EDL_E2E_PROJECT`` to its own Compose project (``edl-e2e...``). On
the everyday ``edl`` lake a batch rebuild of ``payments`` would overwrite the streamed rows.

    uv run scripts/run_e2e.py
"""

from __future__ import annotations

import os
import subprocess
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
import trino
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(REPO_ROOT / ".env")

PROJECT_PREFIX = "edl-e2e"
SPARK_PROFILES = ("--profile", "spark", "--profile", "catalog", "--profile", "lake")
# As in scripts/run_e2e.py: a throwaway Spark container in local mode, no cluster.
SPARK_RUN = ("run", "--rm", "--no-deps", "-e", "SPARK_MASTER=local[2]", "-e", "SPARK_DRIVER_MEMORY=1g", "spark")
SPARK_TIMEOUT = 3600


@pytest.fixture(scope="session")
def e2e_project() -> str:
    project = os.environ.get("EDL_E2E_PROJECT", "")
    if not project.startswith(PROJECT_PREFIX) or os.environ.get("COMPOSE_PROJECT_NAME") != project:
        pytest.skip("E2E tests run only inside scripts/run_e2e.py, on the lake it built")
    return project


@pytest.fixture(scope="session")
def as_of(e2e_project: str) -> str:
    """The day the first Gold build answered for; the rebuild must answer for the same day."""
    value = os.environ.get("EDL_E2E_AS_OF")
    if not value:
        pytest.fail("EDL_E2E_AS_OF is not set; run the suite through scripts/run_e2e.py")
    return value


@pytest.fixture(scope="session")
def lake(e2e_project: str) -> Iterator[trino.dbapi.Connection]:
    conn = trino.dbapi.connect(
        host=os.environ.get("TRINO_HOST") or "127.0.0.1",
        port=int(os.environ.get("TRINO_HOST_PORT") or 8085),
        user="edl-e2e",
        catalog="lake",
    )
    yield conn
    conn.close()


@pytest.fixture(scope="session")
def spark(e2e_project: str) -> Callable[..., None]:
    """Run one job of this repository in a throwaway Spark container of the E2E project."""

    def run(script: str, *args: str) -> None:
        command = ["docker", "compose", "-p", e2e_project, *SPARK_PROFILES, *SPARK_RUN, f"/opt/edl/{script}", *args]
        result = subprocess.run(
            command,
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=SPARK_TIMEOUT,
            check=False,
        )
        assert result.returncode == 0, f"{' '.join(command)}\n{result.stdout[-4000:]}\n{result.stderr[-4000:]}"

    return run
