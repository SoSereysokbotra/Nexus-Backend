"""The M2 lake checks, driven from pytest against the running stack (spec §18 M2, §10.1).

The checks need Spark and the lake, so the real work runs in the Spark container
(`silver_checks.py`, but it is a Spark job, not a test: the image has no pytest). This module
runs that job and reads its JSON lines, so from the host:

    docker compose --profile spark,catalog,lake up -d
    docker compose --profile spark,catalog,lake run --rm spark \
        /opt/edl/processing/silver/build.py --tables all
    uv run pytest -m integration tests/integration/processing

The job rewrites the real Silver tables with full rebuilds, which is the property under test:
the rebuild must leave the published rows exactly as they were (§7.3).
"""

from __future__ import annotations

import json
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
CHECKS = "/opt/edl/tests/integration/processing/silver_checks.py"
TIMEOUT = 3600  # three full rebuilds per table, plus two scratch builds

pytestmark = pytest.mark.integration


def test_the_silver_merge_is_idempotent_and_order_independent():
    result = subprocess.run(
        [
            "docker",
            "compose",
            "--profile",
            "spark,catalog,lake",
            "run",
            "--rm",
            "spark",
            CHECKS,
        ],
        cwd=REPO_ROOT,
        capture_output=True,
        text=True,
        timeout=TIMEOUT,
    )
    checks = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
    assert result.returncode == 0, f"{result.stdout[-4000:]}\n{result.stderr[-4000:]}"

    assert checks, "the checks job printed no result"
    failed = [check for check in checks if check["status"] != "PASSED"]
    assert not failed, json.dumps(failed, indent=2)

    # Two tables, each judged on the rebuild, the second rebuild, the reverse order and a shuffle.
    names = {check["check"] for check in checks}
    for table in ("policies", "claims"):  # payments are streamed from M4: a batch rebuild would undo CDC rows
        for suffix in ("rebuild-equals-incremental", "merge-idempotent", "reverse-apply-order", "shuffle-input"):
            assert f"{table}/{suffix}" in names, f"no {suffix} check for {table}"
