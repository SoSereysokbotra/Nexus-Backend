"""The Gold checks need the lake built and Trino up (spec §18 M3).

They read the source databases directly and Gold through Trino, so they skip when Trino is
not running (CI's integration job starts neither Spark nor Trino). Locally:

    docker compose --profile lake,apps,catalog,spark,query up -d --wait
    docker compose --profile spark,catalog,lake run --rm spark \
        /opt/edl/processing/gold/build.py --dataset all
    uv run pytest -m integration tests/integration/gold
"""

from __future__ import annotations

import os
import socket
from pathlib import Path

import pytest
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[3]
load_dotenv(REPO_ROOT / ".env")


def trino_port() -> int:
    return int(os.environ.get("TRINO_HOST_PORT") or 8085)


def trino_is_up(timeout: float = 2.0) -> bool:
    try:
        with socket.create_connection(("127.0.0.1", trino_port()), timeout=timeout):
            return True
    except OSError:
        return False


@pytest.fixture(autouse=True, scope="session")
def _query_stack() -> None:
    if not trino_is_up():
        pytest.skip("Trino is not running; start the query, catalog and lake profiles")
