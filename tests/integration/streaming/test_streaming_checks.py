"""The M4 streaming checks, driven from pytest against the running stack (spec §18 M4).

The checks need Spark and the lake, so the real work runs in the Spark container
(`streaming_checks.py`, but it is a Spark job, not a test: the image has no pytest). This
module runs that job and reads its JSON lines, so from the host:

    docker compose --profile lake --profile sources --profile apps --profile catalog \
        --profile streaming up -d --wait
    uv run pytest -m integration tests/integration/streaming

Every check works on scratch tables (`_check_*`) and compares the real `silver.payments` with
the M3 batch path; it does not modify the published tables.
"""

from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[3]
CHECKS = "/opt/edl/tests/integration/streaming/streaming_checks.py"
TIMEOUT = 3600

pytestmark = pytest.mark.integration


def test_the_m4_streaming_checks_pass():
    env = os.environ | {"SPARK_STORAGE_ROLE": "STREAMING", "SPARK_MASTER": "local[2]"}
    result = subprocess.run(
        [
            "docker",
            "compose",
            "--profile",
            "spark,catalog,lake,streaming",
            "run",
            "--rm",
            "--no-deps",
            "-T",
            "spark",
            CHECKS,
        ],
        cwd=REPO_ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=TIMEOUT,
    )
    checks = [json.loads(line) for line in result.stdout.splitlines() if line.startswith("{")]
    assert result.returncode == 0, f"{result.stdout[-4000:]}\n{result.stderr[-4000:]}"
    assert checks, "the checks job printed no result"
    failed = [check for check in checks if check["status"] == "FAILED"]
    assert not failed, json.dumps(failed, indent=2)

    names = {check["check"] for check in checks}
    expected = {
        "payments/insert-update-delete",
        "payments/types-survive-the-envelope",
        "payments/replayed-epoch-adds-no-bronze-rows",
        "payments/duplicates-change-nothing",
        "payments/reverse-order-gives-the-same-state",
        "payments/bronze-only-appends",
        "payments/poison-goes-to-the-dlq-and-the-rest-arrives",
        "payments/a-bad-value-is-quarantined",
        "maintenance/compaction-leaves-at-most-10-files",
        "maintenance/bronze-history-has-no-overwrite",
        "cutover/the-stream-refuses-to-start-before-it",
        "cutover/cdc-wins-after-it",
        "events/duplicates-in-a-batch-are-dropped-and-counted",
        "events/unknown-versions-and-bad-payloads-are-quarantined",
        "events/poison-goes-to-the-dlq",
        "events/money-survives",
        "equivalence/cdc-equals-batch",
    }
    missing = expected - names
    assert not missing, f"checks did not run: {sorted(missing)}"
