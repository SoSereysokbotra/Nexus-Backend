"""The platform_meta store against the running database (spec §5.1 guarantees).

Needs the `sources` profile and the schema applied:
    docker compose --profile lake up -d --wait platform-meta-db
    uv run python -m ingestion.metadata migrate
    uv run pytest -m integration tests/integration/ingestion/test_metadata_store.py

Every test uses its own source_system name and deletes its rows afterwards, so the real
watermarks of crm, policy, payment and claims are never touched.

Each check reads through a SECOND connection: what one connection sees of its own writes
proves nothing about what was committed.
"""

from __future__ import annotations

import uuid
from datetime import UTC, date, datetime, timedelta

import psycopg
import pytest

from ingestion.metadata.schema import Connection
from ingestion.metadata.store import HISTORY_START, BatchSpec, GoldPublish, MetadataStore

pytestmark = pytest.mark.integration

W0 = datetime(2026, 12, 1, tzinfo=UTC)
W1 = W0 + timedelta(hours=1)
W2 = W1 + timedelta(hours=1)


@pytest.fixture(scope="module")
def connection() -> Connection:
    connection = Connection.from_env()
    try:
        missing = connection.missing()
    except psycopg.OperationalError as exc:
        pytest.fail(
            f"platform_meta not reachable; start it with: docker compose --profile lake up -d --wait "
            f"platform-meta-db ({exc})"
        )
    if missing:
        pytest.fail(f"schema not applied ({missing}); run: uv run python -m ingestion.metadata migrate")
    return connection


@pytest.fixture
def source(connection: Connection):
    name = f"test_{uuid.uuid4().hex[:10]}"
    yield name
    with connection.connect("app", autocommit=True) as conn:
        for table in ("batch_runs", "ingestion_watermarks", "dq_results"):
            conn.execute(f"DELETE FROM {table} WHERE source_system = %s", (name,))
        for table in ("silver_batches", "silver_runs"):
            conn.execute(f"DELETE FROM {table} WHERE entity = %s", (f"{name}.things",))
        conn.execute("DELETE FROM gold_publishes WHERE dataset = %s", (name,))


@pytest.fixture
def store(connection: Connection):
    with MetadataStore(connection.connect("app", autocommit=True)) as store:
        yield store


@pytest.fixture
def reader(connection: Connection):
    with connection.connect("extract", autocommit=True) as conn:
        yield conn


def spec(source: str, start: datetime = HISTORY_START, end: datetime = W1) -> BatchSpec:
    return BatchSpec(f"{source}-{start:%Y%m%d%H}-{end:%Y%m%d%H}", source, "things", start, end)


def committed_watermark(reader: psycopg.Connection, source: str) -> datetime | None:
    row = reader.execute(
        "SELECT last_watermark FROM ingestion_watermarks WHERE source_system = %s", (source,)
    ).fetchone()
    return row[0] if row else None


def status(reader: psycopg.Connection, batch_id: str) -> tuple:
    return reader.execute(
        "SELECT status, attempt, row_count, bytes, files FROM batch_runs WHERE batch_id = %s", (batch_id,)
    ).fetchone()


def test_commit_is_durable_and_advances_the_watermark(store, reader, source):
    batch = spec(source)
    started = store.start(batch, contract_version=1)
    assert started.attempt == 1
    # A read on the store's connection between start and commit must not turn the commit
    # into a savepoint that is rolled back on close (the autocommit requirement).
    assert store.watermark(source, "things") is None
    assert status(reader, batch.batch_id)[0] == "RUNNING"

    store.commit(batch, row_count=3, files=["a.parquet"], bytes_written=1234)

    assert status(reader, batch.batch_id) == ("COMMITTED", 1, 3, 1234, ["a.parquet"])
    assert committed_watermark(reader, source) == W1


def test_failure_keeps_the_previous_watermark(store, reader, source):
    first = spec(source)
    store.start(first)
    store.commit(first, row_count=1, files=["a.parquet"])
    second = spec(source, W1, W2)
    store.start(second)

    store.fail(second, "connection reset")

    assert status(reader, second.batch_id)[0] == "FAILED"
    assert committed_watermark(reader, source) == W1


def test_rerun_reuses_the_batch_and_keeps_ingested_at(store, reader, source):
    batch = spec(source)
    first = store.start(batch)
    store.fail(batch, "boom")

    second = store.start(batch)

    assert second.attempt == 2
    assert second.ingested_at == first.ingested_at
    assert reader.execute("SELECT count(*) FROM batch_runs WHERE source_system = %s", (source,)).fetchone()[0] == 1


def commit(store: MetadataStore, batch: BatchSpec) -> None:
    store.start(batch)
    store.commit(batch, row_count=0, files=[])


def test_an_old_window_never_rewinds_the_watermark(store, reader, source):
    commit(store, spec(source, HISTORY_START, W2))

    commit(store, spec(source, HISTORY_START, W1))
    commit(store, spec(source, W0, W1))

    assert committed_watermark(reader, source) == W2


def test_an_incremental_window_overlapping_the_watermark_moves_it(store, reader, source):
    commit(store, spec(source, HISTORY_START, W1))

    commit(store, spec(source, W1 - timedelta(minutes=5), W2))

    assert committed_watermark(reader, source) == W2


def test_a_replay_inside_history_creates_no_watermark(store, reader, source):
    # Rows before W0 have never been extracted: a watermark at W1 would skip them for good.
    commit(store, spec(source, W0, W1))

    assert committed_watermark(reader, source) is None


def test_a_window_beyond_a_gap_keeps_the_watermark(store, reader, source):
    commit(store, spec(source, HISTORY_START, W0))

    commit(store, spec(source, W1, W2))

    assert committed_watermark(reader, source) == W0


def test_only_a_running_batch_can_be_committed(store, source):
    batch = spec(source)
    store.start(batch)
    store.fail(batch, "boom")

    with pytest.raises(RuntimeError, match="not RUNNING"):
        store.commit(batch, row_count=0, files=[])


def test_dq_results_are_upserted_per_rule(store, reader, source):
    for failed in (2, 0):
        store.record_dq(
            run_id="r1",
            source_system=source,
            source_entity="things",
            rule_id="CUS-002",
            severity="error",
            passed=10,
            failed=failed,
        )

    rows = reader.execute(
        "SELECT passed_count, failed_count FROM dq_results WHERE source_system = %s", (source,)
    ).fetchall()
    assert rows == [(10, 0)]


def test_the_read_only_role_cannot_write(reader, source):
    with pytest.raises(psycopg.errors.ReadOnlySqlTransaction):
        reader.execute(
            "INSERT INTO ingestion_watermarks (source_system, source_entity, last_watermark) "
            "VALUES (%s, 'things', now())",
            (source,),
        )


# ---------------------------------------------------------------- Silver runs (§7.2, §7.3)


def silver_run(reader: psycopg.Connection, run_id: str) -> tuple:
    return reader.execute(
        "SELECT status, source_batches, rows_upserted, rows_quarantined, error FROM silver_runs WHERE run_id = %s",
        (run_id,),
    ).fetchone()


def two_committed_batches(store: MetadataStore, source: str) -> tuple[BatchSpec, BatchSpec]:
    first, second = spec(source), spec(source, W1, W2)
    commit(store, first)
    commit(store, second)
    return first, second


def test_a_committed_silver_run_takes_its_batches_off_the_pending_list(store, reader, source):
    first, second = two_committed_batches(store, source)
    entity = f"{source}.things"
    assert [b.batch_id for b in store.pending_batches(source, "things")] == [first.batch_id, second.batch_id]

    store.start_silver("run-1", entity)
    store.commit_silver("run-1", entity, batch_ids=[first.batch_id], rows_upserted=5, rows_quarantined=1)

    assert silver_run(reader, "run-1") == ("COMMITTED", [first.batch_id], 5, 1, None)
    assert [b.batch_id for b in store.pending_batches(source, "things")] == [second.batch_id]
    assert len(store.committed_batches(source, "things")) == 2


def test_a_failed_silver_run_leaves_its_batches_pending(store, reader, source):
    first, _ = two_committed_batches(store, source)
    entity = f"{source}.things"

    store.start_silver("run-1", entity)
    store.fail_silver("run-1", "MERGE failed")

    assert silver_run(reader, "run-1")[0::4] == ("FAILED", "MERGE failed")
    assert len(store.pending_batches(source, "things")) == 2
    with pytest.raises(RuntimeError, match="not RUNNING"):
        store.commit_silver("run-1", entity, batch_ids=[first.batch_id], rows_upserted=0, rows_quarantined=0)


def test_a_full_rebuild_records_the_same_batches_again(store, reader, source):
    first, second = two_committed_batches(store, source)
    entity = f"{source}.things"
    batch_ids = [first.batch_id, second.batch_id]
    store.start_silver("run-1", entity)
    store.commit_silver("run-1", entity, batch_ids=batch_ids, rows_upserted=5, rows_quarantined=0)

    store.start_silver("run-2", entity, full_rebuild=True)
    store.commit_silver("run-2", entity, batch_ids=batch_ids, rows_upserted=5, rows_quarantined=0)

    rows = reader.execute(
        "SELECT batch_id, run_id FROM silver_batches WHERE entity = %s ORDER BY batch_id", (entity,)
    ).fetchall()
    assert sorted(rows) == sorted((batch_id, "run-2") for batch_id in batch_ids)
    assert silver_run(reader, "run-1")[0] == "COMMITTED"  # the earlier run keeps its record
    assert store.pending_batches(source, "things") == []


def gold(source: str, status: str, **fields) -> GoldPublish:
    return GoldPublish(
        publish_id=f"{source}-{status}"[:40],
        job_id="job-1",
        dataset=source,
        as_of_date=date(2026, 12, 16),
        status=status,
        started_at=datetime(2026, 12, 17, 2, tzinfo=UTC),
        **fields,
    )


def test_gold_outcomes_are_logged_with_their_snapshot_and_exclusions(store, reader, source):
    store.record_gold_publish(gold(source, "PUBLISHED", snapshot_id=42, row_count=7, excluded={"orphan_claims": 3}))
    store.record_gold_publish(gold(source, "BLOCKED", error="error rate over 5.00%"))

    rows = reader.execute(
        "SELECT status, snapshot_id, row_count, excluded, error FROM gold_publishes WHERE dataset = %s ORDER BY status",
        (source,),
    ).fetchall()
    assert rows == [
        ("BLOCKED", None, None, None, "error rate over 5.00%"),
        ("PUBLISHED", 42, 7, {"orphan_claims": 3}, None),
    ]


def test_a_published_outcome_needs_its_snapshot(store, source):
    with pytest.raises(ValueError, match="snapshot"):
        store.record_gold_publish(gold(source, "PUBLISHED"))
