"""Running the pipelines twice changes nothing (spec §10.1, §14).

§10.1's acceptance test: running any pipeline twice over the same window leaves the row
counts and a content checksum unchanged in Silver and Gold. The lake was built once by
``scripts/run_e2e.py``; this test builds it again from the same Bronze, Silver with ``--full``
(every batch again) and Gold with ``--full`` (closed months too) for the same as-of day, and
compares every Silver and Gold table, quarantine tables included.

The checksum is Trino's ``checksum()`` over a row of every column: a hash of each row,
combined so that the row order does not matter. Each rebuilt table must also have a new
Iceberg snapshot, so a rebuild that wrote nothing cannot pass for an idempotent one.

One column is left out, in the quarantine tables only: ``quarantined_at``. It is the time the
row was last written (``docs/data-dictionary/silver.md``), so a rerun that quarantines the same
record again moves it on purpose, and ``rb-rollback.md`` uses it to find the rows a bad run
wrote. Every other quarantine column (the record, its rules and reasons, its status) must
stay the same.

Bronze is not rebuilt here: rerunning an extraction window is tested in
``tests/integration/ingestion/test_extract_live.py`` (§18 M1).
"""

from __future__ import annotations

import pytest

pytestmark = pytest.mark.e2e

# Write-time columns, per table name prefix: a rerun moves them by design (see above).
WRITE_TIME_COLUMNS = {"quarantine_": ("quarantined_at",)}
# The tables a rebuild must commit again. Others (quarantine, child tables) are compared too.
MUST_COMMIT = {
    "silver": ("country_region", "customers", "policies", "claims", "payments"),
    "gold": ("customer_360", "monthly_revenue_v2", "claims_analytics", "policy_performance", "payment_delinquency"),
}


def rows(conn, sql: str, *params: object) -> list[tuple]:
    cursor = conn.cursor()
    cursor.execute(sql, list(params) if params else None)
    return cursor.fetchall()


def tables(conn) -> list[tuple[str, str]]:
    found = rows(
        conn,
        "SELECT table_schema, table_name FROM information_schema.tables "
        "WHERE table_schema IN ('silver', 'gold') AND table_type = 'BASE TABLE' ORDER BY 1, 2",
    )
    return [(schema, name) for schema, name in found]


def content(conn, schema: str, table: str) -> dict[str, object]:
    """Row count and an order-independent checksum of every column, plus the current snapshot."""
    columns = [
        name
        for (name,) in rows(
            conn,
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = ? AND table_name = ? ORDER BY ordinal_position",
            schema,
            table,
        )
    ]
    assert columns, f"{schema}.{table} has no columns"
    for prefix, skipped in WRITE_TIME_COLUMNS.items():
        if table.startswith(prefix):
            assert set(skipped) <= set(columns), f"{schema}.{table} has no {skipped}"
            columns = [name for name in columns if name not in skipped]
    row = ", ".join(f'"{name}"' for name in columns)
    count, digest = rows(conn, f'SELECT count(*), to_hex(checksum(ROW({row}))) FROM {schema}."{table}"')[0]
    snapshot = rows(conn, f'SELECT snapshot_id FROM {schema}."{table}$snapshots" ORDER BY committed_at DESC LIMIT 1')
    return {"rows": count, "checksum": digest, "snapshot": snapshot[0][0] if snapshot else None}


def lake_state(conn) -> dict[str, dict[str, object]]:
    return {f"{schema}.{table}": content(conn, schema, table) for schema, table in tables(conn)}


def test_rebuilding_silver_and_gold_changes_no_row_count_and_no_checksum(lake, spark, as_of):
    before = lake_state(lake)
    for schema, names in MUST_COMMIT.items():
        for name in names:
            key = f"{schema}.{name}"
            assert key in before, f"{key} is missing; the E2E run should have built it"
            assert before[key]["rows"], f"{key} is empty, so a rebuild would prove nothing"

    spark("processing/silver/build.py", "--tables", "all", "--full")
    # This lake has no stream: its payments were loaded in batch, so they are rebuilt in batch.
    spark("processing/silver/build.py", "--tables", "payments", "--full", "--allow-disabled")
    spark("processing/gold/build.py", "--dataset", "all", "--full", "--as-of", as_of)

    after = lake_state(lake)
    assert sorted(after) == sorted(before), "the rebuild added or removed a table"

    for schema, names in MUST_COMMIT.items():
        for name in names:
            key = f"{schema}.{name}"
            assert after[key]["snapshot"] != before[key]["snapshot"], f"{key} has no new snapshot: nothing was rebuilt"

    changed = {
        key: {"before": before[key], "after": after[key]}
        for key in before
        if (before[key]["rows"], before[key]["checksum"]) != (after[key]["rows"], after[key]["checksum"])
    }
    report = "\n".join(
        f"{key}: {value['before']['rows']} rows {value['before']['checksum']} -> "
        f"{value['after']['rows']} rows {value['after']['checksum']}"
        for key, value in sorted(changed.items())
    )
    assert not changed, f"a rebuild over the same data changed {len(changed)} table(s):\n{report}"
    for key in sorted(after):
        print(f"{key}: {after[key]['rows']} rows, checksum {after[key]['checksum']}")
