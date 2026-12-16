"""The streaming checks need the Spark stack: the catalog, Spark and the lake (spec §15.2).

They are integration tests, but a heavier kind than the rest: they read Silver tables through
the Hive Metastore. CI's integration job starts only the `lake` and `apps` profiles, so without
a metastore these tests skip instead of failing on a stack that was never started. Locally:

    docker compose --profile lake --profile sources --profile apps --profile catalog \
        --profile streaming up -d --wait
    uv run pytest -m integration tests/integration/streaming
"""

from __future__ import annotations

import os
import socket
from pathlib import Path

import pytest
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[3]
load_dotenv(REPO_ROOT / ".env")


def metastore_is_up(timeout: float = 2.0) -> bool:
    """Whether the Hive Metastore accepts connections on its published host port."""
    port = int(os.environ.get("HIVE_METASTORE_HOST_PORT") or 9083)
    try:
        with socket.create_connection(("127.0.0.1", port), timeout=timeout):
            return True
    except OSError:
        return False


@pytest.fixture(autouse=True, scope="session")
def _spark_stack() -> None:
    if not metastore_is_up():
        pytest.skip("the Hive Metastore is not running; start the spark, catalog and lake profiles")
