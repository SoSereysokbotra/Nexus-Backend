"""Hive answers like Trino for every Gold table (spec §18 M7, ADR-027).

``scripts/run_e2e.py`` starts HiveServer2 (the ``hive`` profile) over the same metastore Trino
uses. For each Gold table, the whole table is read through both engines and compared row by
row, after the two engines' text forms are brought to one (decimals at their scale, timestamps
in UTC). Hive's read is a plain fetch through Iceberg's Hive runtime; one aggregate per table
also runs Hive's local MapReduce.

Hive is reached with Beeline inside its container (it has no host port), as CSV.
"""

from __future__ import annotations

import csv
import io
import subprocess
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import pytest

pytestmark = pytest.mark.e2e

REPO_ROOT = Path(__file__).resolve().parents[2]
PROFILES = ("--profile", "lake", "--profile", "catalog", "--profile", "hive")
HIVE_TIMEOUT = 600


@pytest.fixture(scope="module")
def hive(e2e_project: str) -> Callable[[str], list[list[str]]]:
    """Run one statement in HiveServer2 and return its rows as text, without the header."""

    def run(sql: str) -> list[list[str]]:
        command = [
            "docker", "compose", "-p", e2e_project, *PROFILES, "exec", "-T", "hiveserver2",
            "edl-beeline", "--silent=true", "--outputformat=csv2", "--showHeader=false", "-e", sql,
        ]  # fmt: skip
        result = subprocess.run(
            command,
            cwd=REPO_ROOT,
            capture_output=True,
            text=True,
            encoding="utf-8",
            errors="replace",
            timeout=HIVE_TIMEOUT,
            check=False,
        )
        assert result.returncode == 0, f"{sql}\n{result.stdout[-2000:]}\n{result.stderr[-3000:]}"
        return [row for row in csv.reader(io.StringIO(result.stdout)) if row]

    return run


def gold_tables(lake) -> list[str]:
    cur = lake.cursor()
    cur.execute("SELECT table_name FROM information_schema.tables WHERE table_schema = 'gold' ORDER BY 1")
    return [row[0] for row in cur.fetchall()]


def columns(lake, table: str) -> list[tuple[str, str]]:
    cur = lake.cursor()
    cur.execute(
        "SELECT column_name, data_type FROM information_schema.columns "
        "WHERE table_schema = 'gold' AND table_name = ? ORDER BY ordinal_position",
        [table],
    )
    return [(row[0], row[1]) for row in cur.fetchall()]


def trino_name(name: str) -> str:
    return f'"{name}"'


def hive_name(name: str) -> str:
    return f"`{name}`"


def _timestamp(value: Any) -> str:
    """One text form for a timestamp from either engine: UTC, microseconds."""
    if isinstance(value, datetime):
        moment = value.astimezone(UTC).replace(tzinfo=None) if value.tzinfo else value
    else:
        text = str(value).removesuffix(" Z").removesuffix(" UTC")
        day, _, fraction = text.partition(".")
        moment = datetime.fromisoformat(f"{day}.{(fraction or '0').ljust(6, '0')[:6]}")
    return moment.isoformat(sep=" ", timespec="microseconds")


def normal(value: Any, kind: str) -> Any:
    """A value from Trino (typed) or Hive (text) in one comparable form."""
    if value is None or value == "NULL":
        return None
    if kind.startswith("decimal"):
        scale = int(kind.rstrip(")").split(",")[1]) if "," in kind else 0
        return str(Decimal(str(value)).quantize(Decimal(1).scaleb(-scale)))
    if kind in ("bigint", "integer", "smallint", "tinyint"):
        return int(value)
    if kind in ("double", "real"):
        return float(value)
    if kind == "boolean":
        return value if isinstance(value, bool) else value == "true"
    if kind == "date":
        return str(value)
    if kind.startswith("timestamp"):
        return _timestamp(value)
    if kind.startswith("varchar") or kind == "char":
        return str(value)
    raise AssertionError(f"no comparison defined for type {kind}")


def _sorted(rows: list[tuple[Any, ...]]) -> list[tuple[Any, ...]]:
    return sorted(rows, key=lambda row: tuple((item is None, str(item)) for item in row))


def test_every_gold_table_reads_the_same_in_hive_and_trino(lake, hive):
    tables = gold_tables(lake)
    assert tables, "gold has no tables"
    report = []
    for table in tables:
        cols = columns(lake, table)
        kinds = [kind for _, kind in cols]
        cur = lake.cursor()
        cur.execute(f"SELECT {', '.join(trino_name(name) for name, _ in cols)} FROM gold.{table}")
        trino_rows = _sorted([tuple(normal(v, k) for v, k in zip(row, kinds, strict=True)) for row in cur.fetchall()])
        hive_text = hive(f"SELECT {', '.join(hive_name(name) for name, _ in cols)} FROM gold.{table}")
        hive_rows = _sorted([tuple(normal(v, k) for v, k in zip(row, kinds, strict=True)) for row in hive_text])
        assert len(hive_rows) == len(trino_rows), f"{table}: Hive {len(hive_rows)} rows, Trino {len(trino_rows)}"
        different = [(h, t) for h, t in zip(hive_rows, trino_rows, strict=True) if h != t]
        assert not different, f"{table}: {len(different)} rows differ; first, Hive then Trino: {different[0]}"
        report.append(f"{table} {len(trino_rows)} rows x {len(cols)} columns")
    print("Hive = Trino:", "; ".join(report))


def test_an_aggregate_per_gold_table_runs_in_hive_and_matches_trino(lake, hive):
    report = []
    for table in gold_tables(lake):
        cols = columns(lake, table)
        numeric = next((name for name, kind in cols if kind.startswith("decimal") or kind == "bigint"), None)
        (hive_row,) = hive(f"SELECT count(*), {f'sum({hive_name(numeric)})' if numeric else '0'} FROM gold.{table}")
        cur = lake.cursor()
        cur.execute(f"SELECT count(*), {f'sum({trino_name(numeric)})' if numeric else '0'} FROM gold.{table}")
        trino_count, trino_total = cur.fetchone()
        assert int(hive_row[0]) == trino_count, f"{table}: count Hive {hive_row[0]}, Trino {trino_count}"
        if numeric:
            hive_total = None if hive_row[1] == "NULL" else Decimal(hive_row[1])
            trino_value = None if trino_total is None else Decimal(str(trino_total))
            assert hive_total == trino_value, f"{table}: sum({numeric}) Hive {hive_row[1]}, Trino {trino_total}"
        report.append(f"{table} {trino_count} rows, sum({numeric}) = {trino_total}")
    print("Hive aggregates:", "; ".join(report))
