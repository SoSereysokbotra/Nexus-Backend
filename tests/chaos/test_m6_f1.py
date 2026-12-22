"""F1: source database unavailable during extraction (spec §10.2, M6).

Runs only in the disposable edl-chaos project, marked `chaos`.
"""

from __future__ import annotations

import json
import os
from datetime import datetime
from typing import Any

import httpx
import psycopg
import pytest
from chaos_support import (
    bronze_rows,
    compose,
    postgres_table_state,
    run_extraction,
    service_running,
    wait_until,
)

from ingestion import contracts
from ingestion.metadata.schema import Connection
from ingestion.metadata.store import MetadataStore

pytestmark = pytest.mark.chaos

CONTRACT = "crm.customers"
TIMEOUT_CREDENTIALS = "never-printed"


def _customer_columns() -> list[str]:
    return [column.name for column in contracts.load(CONTRACT).columns]


def _batch_rows() -> list[tuple[str, str]]:
    with Connection.from_env().connect("app", autocommit=True) as conn:
        return [
            (row[0], row[1])
            for row in conn.execute(
                "SELECT batch_id, status FROM batch_runs "
                "WHERE source_system = 'crm' AND source_entity = 'customers' "
                "ORDER BY started_at, batch_id"
            ).fetchall()
        ]


def _pg_ready(env: dict[str, str]) -> bool:
    port = int(env.get("CRM_DB_HOST_PORT", "5433"))
    try:
        with psycopg.connect(
            host="127.0.0.1",
            port=port,
            dbname="crm_db",
            user="crm_extract",
            password=env["CRM_DB_EXTRACT_PASSWORD"],
            autocommit=True,
            connect_timeout=3,
        ) as conn:
            return conn.execute("SELECT 1").fetchone()[0] == 1
    except Exception:  # noqa: BLE001 - keep polling
        return False


def _summary(process: Any) -> dict[str, Any]:
    lines = [line for line in process.stdout.splitlines() if line.strip()]
    assert lines, f"extractor printed no summary; stderr={process.stderr[-2000:]}"
    return json.loads(lines[-1])


def test_f1_source_database_unavailable_during_extraction(chaos_env: dict[str, str]) -> None:
    contract = contracts.load(CONTRACT)
    columns = _customer_columns()
    order_by = list(contract.primary_key)
    metadata = MetadataStore()
    with metadata:
        # 1. Baseline incremental extraction: establish the real watermark.
        baseline = run_extraction(chaos_env, CONTRACT)
        assert baseline.returncode == 0, baseline.stdout + baseline.stderr[-2000:]
        baseline_summary = _summary(baseline)
        assert baseline_summary["status"] in ("COMMITTED", "SKIPPED")

        # Make one real change through customer-service v2 (v2 keeps the deprecated-v1
        # alert evidence clean for the separate alert test).
        count, _source_checksum, rows = postgres_table_state(
            contract.source_entity, columns, order_by, source_prefix="crm", dbname="crm_db"
        )
        assert count > 0
        index = {name: i for i, name in enumerate(columns)}
        active = [row for row in rows if row[index["deleted_at"]] is None]
        assert active, "seed produced no active customer"
        customer_id = active[0][index["customer_id"]]
        new_city = f"ChaosCity-{int(datetime.now().timestamp())}"
        port = os.environ.get("CUSTOMER_SERVICE_HOST_PORT", "8081")
        headers = {"Authorization": f"ApiKey {chaos_env['SIMULATOR_API_KEY']}"}
        response = httpx.patch(
            f"http://127.0.0.1:{port}/v2/customers/{customer_id}",
            json={"city": new_city},
            headers=headers,
            timeout=15,
        )
        assert response.status_code == 200, response.text

        # 2. Before state: watermark, source rows/checksum, batch state.
        watermark_before = metadata.watermark("crm", "customers")
        assert watermark_before is not None
        count_before, checksum_before, _ = postgres_table_state(
            contract.source_entity, columns, order_by, source_prefix="crm", dbname="crm_db"
        )
        committed_before = metadata.committed_batches("crm", "customers")
        batches_before = _batch_rows()

        # 3. Break one dependency: stop the crm-db container of edl-chaos.
        try:
            compose("stop", "crm-db", env=chaos_env, timeout=60)
            wait_until(lambda: not service_running("crm-db"), timeout=60, message="crm-db did not stop")

            # 4. Failure must be visible: non-zero exit, FAILED summary, connection error in logs.
            failed = run_extraction(chaos_env, CONTRACT, timeout=420)
            failed_summary = _summary(failed)
            combined = (failed.stdout + "\n" + failed.stderr).lower()
            assert failed.returncode != 0
            assert failed_summary["status"] == "FAILED"
            assert failed_summary.get("error")
            assert any(word in combined for word in ("connection", "connect", "refused", "server closed")), (
                f"failure was not visible in the extractor logs: {combined[-2000:]}"
            )

            # 5. The watermark and batch state must not move on failure.
            assert metadata.watermark("crm", "customers") == watermark_before
            assert metadata.committed_batches("crm", "customers") == committed_before
            assert _batch_rows() == batches_before, "a failed extraction must not commit a batch"
        finally:
            # 6. Restore the dependency even if an assertion failed.
            compose("start", "crm-db", env=chaos_env, timeout=60)
            wait_until(lambda: _pg_ready(chaos_env), timeout=180, message="crm-db did not become ready")

        # 7. Recovery run: catches up from the unchanged watermark.
        recovered = run_extraction(chaos_env, CONTRACT)
        assert recovered.returncode == 0, recovered.stdout + recovered.stderr[-2000:]
        summary = _summary(recovered)
        assert summary["status"] == "COMMITTED"
        assert summary["rows"] >= 1

        batch = metadata.batch(summary["batch_id"])
        assert batch is not None
        assert batch.status == "COMMITTED"
        assert batch.row_count == summary["rows"]
        assert batch.files == summary["files"]

        window_start = datetime.fromisoformat(summary["window_start"].replace("Z", "+00:00"))
        window_end = datetime.fromisoformat(summary["window_end"].replace("Z", "+00:00"))
        window_count, window_checksum, _ = postgres_table_state(
            contract.source_entity,
            columns,
            order_by,
            source_prefix="crm",
            dbname="crm_db",
            watermark_column=contract.watermark,
            window_start=window_start,
            window_end=window_end,
        )
        bronze = bronze_rows(CONTRACT, batch.files or [])
        assert len(bronze) == summary["rows"] == window_count
        pk = contract.primary_key[0]
        assert len({row[pk] for row in bronze}) == len(bronze), "duplicate customer in Bronze"
        changed = [row for row in bronze if row[pk] == customer_id]
        assert changed and changed[0]["city"] == new_city

        bronze_ordered = sorted(bronze, key=lambda row: tuple(row[name] for name in contract.primary_key))
        from chaos_support import rows_checksum

        assert rows_checksum([[row[name] for name in columns] for row in bronze_ordered]) == window_checksum
        assert window_checksum != "" and window_count > 0

        # 8. Final state matches the before state: no lost row, no unexpected advance.
        count_after, checksum_after, _ = postgres_table_state(
            contract.source_entity, columns, order_by, source_prefix="crm", dbname="crm_db"
        )
        assert (count_after, checksum_after) == (count_before, checksum_before)
        assert metadata.watermark("crm", "customers") == window_end
        assert metadata.watermark("crm", "customers") > watermark_before
        assert len(metadata.committed_batches("crm", "customers")) == len(committed_before) + 1
        print(
            "\n[F1] failed safely; recovered batch "
            f"{summary['batch_id']} rows={summary['rows']} window={summary['window_start']}..{summary['window_end']}"
        )
