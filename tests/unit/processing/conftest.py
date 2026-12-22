"""A small local SparkSession for the unit tests of Spark code (spec §14).

PySpark is in the optional ``spark`` dependency group, so a plain ``uv sync`` stays small:

    uv sync --group spark
    uv run pytest tests/unit/processing

Without PySpark the tests that use the ``spark`` fixture are skipped. The session is local, one
core, no UI and no catalog: the tests build their DataFrames in memory.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Iterator
from typing import Any

import pytest


@pytest.fixture(scope="session")
def spark() -> Iterator[Any]:
    pytest.importorskip("pyspark", reason="PySpark is in the optional spark group: uv sync --group spark")
    # Spark starts its Python workers with `python3`, which Windows does not have.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    from pyspark.sql import SparkSession

    session = (
        SparkSession.builder.master("local[1]")
        .appName("edl-unit-tests")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.driver.memory", "512m")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
