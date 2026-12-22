"""Fixtures for the M6 chaos tests (spec §10.2, §14).

Run only with the `chaos` marker in the disposable `edl-chaos` Compose project:

    COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos

Safety rules (docs/architecture/m6-chaos-plan.md): the project must be exactly `edl-chaos`,
every Compose call passes `-p edl-chaos`, container labels and host ports are checked, and
cleanup uses `down -v` for `edl-chaos` only.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
from chaos_support import (
    CHAOS_PROJECT,
    EVIDENCE_DIR,
    GROUP1_PROFILES,
    ChaosConfigError,
    check_ports,
    compose,
    load_environment,
    project_containers,
    project_memory_bytes,
    run_host,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
IDENTITIES_FILE = REPO_ROOT / "infrastructure" / "storage" / "seaweedfs" / "generated" / "s3.json"


@pytest.fixture(scope="session")
def chaos_env() -> dict[str, str]:
    """Refuse to run unless the caller selected the exact edl-chaos project; return its env."""
    if os.environ.get("COMPOSE_PROJECT_NAME") != CHAOS_PROJECT:
        pytest.fail(
            f"chaos tests refuse to run: set COMPOSE_PROJECT_NAME={CHAOS_PROJECT} (it was "
            f"{os.environ.get('COMPOSE_PROJECT_NAME')!r})",
            pytrace=False,
        )
    env = load_environment()
    for key in ("COMPOSE_PROJECT_NAME", "S3_HOST_PORT", "S3_ENDPOINT_HOST"):
        os.environ[key] = env[key]
    return env


@pytest.fixture(scope="session", autouse=True)
def chaos_stack(chaos_env: dict[str, str]):
    """Start the Group 1 stack in edl-chaos, prepare it, and always clean it up at the end."""
    try:
        check_ports(chaos_env)
        # Inspect labels before start: anything already labelled edl-chaos must be ours.
        existing = project_containers()
        print(f"\n[chaos] existing edl-chaos containers: {[c['name'] for c in existing]}")
        if not IDENTITIES_FILE.is_file():
            pytest.fail(
                f"missing {IDENTITIES_FILE.relative_to(REPO_ROOT)}; this test will not write the shared "
                "storage identities file. Prepare it outside the chaos project first.",
                pytrace=False,
            )
        compose(
            *GROUP1_PROFILES,
            "up",
            "-d",
            "--build",
            "--wait",
            env=chaos_env,
            timeout=1200,
        )
        after = project_containers()
        assert after, "no edl-chaos containers exist after compose up"
        for container in after:
            assert container["project"] == CHAOS_PROJECT
        memory = project_memory_bytes()
        print(f"[chaos] edl-chaos memory in use: {memory / 1024**3:.2f} GiB (limit 5.8 GiB)")
        assert memory < 5.8 * 1024**3, "edl-chaos memory use is above the 5.8 GiB limit"

        run_host([sys.executable, "scripts/init_object_store.py"], env=chaos_env, timeout=180)
        run_host([sys.executable, "-m", "ingestion.metadata", "migrate"], env=chaos_env, timeout=180)
        run_host([sys.executable, "-m", "generator", "seed", "--size", "small"], env=chaos_env, timeout=900)
        yield
    finally:
        # Finalizer: only the edl-chaos project, after checking its labels. Never prune.
        try:
            for container in project_containers():
                if container["project"] != CHAOS_PROJECT:
                    raise ChaosConfigError(f"unexpected container {container}")
            compose(*GROUP1_PROFILES, "down", "-v", "--remove-orphans", env=chaos_env, timeout=600, check=False)
        except Exception as exc:  # noqa: BLE001 - keep the original test failure if cleanup fails
            print(f"[chaos] cleanup warning: {type(exc).__name__}: {exc}", file=sys.stderr)


@pytest.fixture(scope="session")
def evidence_dir() -> Path:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    return EVIDENCE_DIR
