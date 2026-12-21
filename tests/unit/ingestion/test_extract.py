from __future__ import annotations

import hashlib
import io
import logging
from datetime import UTC, date, datetime, timedelta

import pyarrow.parquet as pq
import pytest

from ingestion import contracts, extract
from ingestion.metadata.store import BatchStart
from ingestion.sources import Window


@pytest.fixture(autouse=True)
def restore_root_logging():
    """extract.main() calls logs.configure(); undo its root handler and levels after each test."""
    root = logging.getLogger()
    handlers, level = list(root.handlers), root.level
    levels = {name: logging.getLogger(name).level for name in ("ingestion", "processing")}
    yield
    for handler in list(root.handlers):
        if getattr(handler, "_edl_json", False):
            root.removeHandler(handler)
    root.handlers[:] = handlers
    root.setLevel(level)
    for name, value in levels.items():
        logging.getLogger(name).setLevel(value)


T0 = datetime(2026, 12, 12, 8, 0, tzinfo=UTC)
NOW = datetime(2026, 12, 12, 10, 0, 0, 250000, tzinfo=UTC)
INGESTED = datetime(2026, 12, 12, 10, 0, 1, tzinfo=UTC)


class FakeMetadata:
    """Records batch state like MetadataStore, in memory."""

    def __init__(self, watermark: datetime | None = None) -> None:
        self.watermarks: dict[tuple[str, str], datetime] = {}
        if watermark is not None:
            self.watermarks[("crm", "customers")] = watermark
        self.batches: dict[str, dict] = {}

    def watermark(self, system, entity):
        return self.watermarks.get((system, entity))

    def start(self, spec, *, contract_version=None, pipeline_run_id=None):
        batch = self.batches.setdefault(spec.batch_id, {"attempt": 0, "ingested_at": INGESTED, "spec": spec})
        batch.update(status="RUNNING", attempt=batch["attempt"] + 1, files=None, version=contract_version)
        return BatchStart(batch["attempt"], batch["ingested_at"])

    def commit(self, spec, *, row_count, files, bytes_written=0):
        batch = self.batches[spec.batch_id]
        assert batch["status"] == "RUNNING"
        batch.update(status="COMMITTED", rows=row_count, files=files, bytes=bytes_written)
        # The same rule as MetadataStore.advance_watermark: only a contiguous window moves it.
        key = (spec.source_system, spec.source_entity)
        current = self.watermarks.get(key)
        if (current is None and spec.window_start == extract.FIRST_WINDOW_START) or (
            current is not None and spec.window_start <= current < spec.window_end
        ):
            self.watermarks[key] = spec.window_end

    def fail(self, spec, error):
        self.batches[spec.batch_id].update(status="FAILED", error=error)

    def set_cursor(self, batch_id, cursor):
        self.batches.setdefault(batch_id, {"attempt": 0, "ingested_at": INGESTED})["cursor"] = cursor

    def resume_cursor(self, batch_id):
        return self.batches.get(batch_id, {}).get("cursor")


class FakeSource:
    def __init__(self, rows, *, now=NOW, fail_reads: int = 0, error: type[BaseException] = ConnectionError):
        self.rows = rows
        self._now = now
        self.fail_reads = fail_reads
        self.error = error
        self.windows: list[Window] = []

    def now(self):
        return self._now

    def read(self, window, chunk_size):
        self.windows.append(window)
        selected = [r for r in self.rows if window.start <= r["updated_at"] < window.end]
        for start in range(0, len(selected), chunk_size):
            if self.fail_reads:
                self.fail_reads -= 1
                raise self.error("source went away")
            yield selected[start : start + chunk_size]


class PagingSource:
    """A resumable source: one chunk per page, a stored cursor, and a failure it plans once."""

    def __init__(self, pages, *, fail_on_page: int | None = None) -> None:
        self.pages = pages
        self.fail_on_page = fail_on_page
        self.cursor = None
        self.on_cursor = None
        self.reads: list[str | None] = []

    def now(self):
        return NOW

    def resume(self, cursor):
        self.cursor = cursor

    def read(self, window, chunk_size):
        self.reads.append(self.cursor)
        start = int(self.cursor[1:]) + 1 if self.cursor else 0
        for index in range(start, len(self.pages)):
            if self.fail_on_page == index:
                self.fail_on_page = None
                raise ConnectionError("the API connection dropped")
            yield self.pages[index]
            if self.on_cursor is not None:
                self.on_cursor(f"p{index}")


def customer(customer_id: int, updated_at: datetime) -> dict:
    return {
        "customer_id": customer_id,
        "first_name": "A",
        "last_name": "B",
        "email": None,
        "phone": None,
        "date_of_birth": None,
        "address_line": None,
        "city": None,
        "country_code": "US",
        "registration_date": date(2025, 1, 1),
        "created_at": T0,
        "updated_at": updated_at,
        "deleted_at": None,
    }


ROWS = [customer(i, T0 + timedelta(minutes=i)) for i in range(1, 6)]


@pytest.fixture
def contract():
    return contracts.load("crm.customers")


def extractor(metadata, object_store, **kwargs):
    kwargs.setdefault("sleep", lambda _: None)
    return extract.Extractor(metadata, object_store, **kwargs)


# --------------------------------------------------------------- window and identity


def test_first_window_starts_at_the_epoch():
    window = extract.plan_window(None, NOW)
    assert window == Window(extract.FIRST_WINDOW_START, NOW)


def test_window_starts_one_overlap_before_the_watermark():
    window = extract.plan_window(T0, NOW, timedelta(minutes=5))
    assert window == Window(T0 - timedelta(minutes=5), NOW)


def test_no_window_when_the_watermark_is_ahead_of_the_source_clock():
    assert extract.plan_window(NOW + timedelta(hours=1), NOW) is None


def test_naive_times_are_refused():
    with pytest.raises(ValueError, match="time zone"):
        extract.plan_window(None, datetime(2026, 12, 12))


def test_batch_id_follows_adr_006():
    window = Window(T0, NOW)
    expected = hashlib.sha256(b"crm|customers|2026-12-12T08:00:00.000000Z|2026-12-12T10:00:00.250000Z").hexdigest()[:16]
    assert extract.batch_id("crm", "customers", window) == expected
    # Equal instants in another time zone are the same window, so the same batch.
    shifted = Window(T0.astimezone(datetime.now().astimezone().tzinfo), NOW)
    assert extract.batch_id("crm", "customers", shifted) == expected
    assert extract.batch_id("crm", "customers", Window(T0, NOW + timedelta(microseconds=1))) != expected


def test_backoff_grows_exponentially_and_is_capped():
    upper = lambda low, high: high  # noqa: E731 - the jitter's upper bound
    assert [extract.backoff(n, upper) for n in range(7)] == [1, 2, 4, 8, 16, 30, 30]


# --------------------------------------------------------------- one run (§5.1)


def test_a_run_commits_the_batch_and_advances_the_watermark(contract, object_store):
    metadata = FakeMetadata(watermark=T0 + timedelta(minutes=2, seconds=30))

    result = extractor(metadata, object_store, chunk_size=2).run(contract, FakeSource(ROWS))

    # Window [watermark - 5 min, now): rows 1..5 are all after T0 - 2.5 min.
    assert result.status == "COMMITTED"
    assert result.rows == 5
    assert len(result.files) == 3
    assert result.window_end == "2026-12-12T10:00:00.250000Z"
    assert metadata.watermarks[("crm", "customers")] == NOW
    batch = metadata.batches[result.batch_id]
    assert (batch["status"], batch["files"], batch["version"]) == ("COMMITTED", result.files, 1)
    assert object_store.list("_staging/") == []
    landed = [pq.read_table(io.BytesIO(object_store.get(key))) for key in result.files]
    assert sum(t.num_rows for t in landed) == 5


def test_only_rows_in_the_window_are_landed(contract, object_store):
    metadata = FakeMetadata()
    window = Window(T0 + timedelta(minutes=2), T0 + timedelta(minutes=4))

    result = extractor(metadata, object_store).run(contract, FakeSource(ROWS), window=window)

    ids = pq.read_table(io.BytesIO(object_store.get(result.files[0]))).column("customer_id").to_pylist()
    assert ids == [2, 3], "start is inclusive, end is exclusive"


def test_an_empty_window_still_commits_and_moves_the_watermark(contract, object_store):
    metadata = FakeMetadata(watermark=NOW - timedelta(minutes=1))

    result = extractor(metadata, object_store).run(contract, FakeSource(ROWS))

    assert (result.status, result.rows, result.files) == ("COMMITTED", 0, [])
    assert metadata.watermarks[("crm", "customers")] == NOW


def test_nothing_to_do_is_skipped(contract, object_store):
    metadata = FakeMetadata(watermark=NOW + timedelta(hours=1))

    result = extractor(metadata, object_store).run(contract, FakeSource(ROWS))

    assert result.status == "SKIPPED"
    assert metadata.batches == {}


def test_a_failure_leaves_no_committed_batch_and_the_watermark_unchanged(contract, object_store):
    metadata = FakeMetadata(watermark=T0)
    source = FakeSource(ROWS, fail_reads=1, error=ValueError)

    with pytest.raises(ValueError):
        extractor(metadata, object_store, chunk_size=2).run(contract, source)

    (batch,) = metadata.batches.values()
    assert batch["status"] == "FAILED"
    assert "ValueError" in batch["error"]
    assert metadata.watermarks[("crm", "customers")] == T0
    assert object_store.list("crm/") == [], "nothing is published before the commit"


def test_a_failure_while_publishing_does_not_commit(contract, object_store):
    metadata = FakeMetadata(watermark=T0)
    object_store.fail_on_copy = "part-00001"

    with pytest.raises(ConnectionError):
        extractor(metadata, object_store, chunk_size=2, retries=0).run(contract, FakeSource(ROWS))

    (batch,) = metadata.batches.values()
    assert batch["status"] == "FAILED"
    assert metadata.watermarks[("crm", "customers")] == T0


def test_connection_errors_are_retried_in_the_same_batch(contract, object_store):
    metadata = FakeMetadata(watermark=T0)
    delays: list[float] = []
    source = FakeSource(ROWS, fail_reads=2)

    result = extractor(metadata, object_store, chunk_size=2, sleep=delays.append).run(contract, source)

    assert result.status == "COMMITTED"
    assert result.attempts == 3
    assert len(delays) == 2
    assert len(metadata.batches) == 1, "retries reuse the batch id"
    assert metadata.batches[result.batch_id]["attempt"] == 3
    assert {w for w in source.windows} == {Window(T0 - timedelta(minutes=5), NOW)}


def test_retries_give_up_after_five(contract, object_store):
    metadata = FakeMetadata(watermark=T0)
    delays: list[float] = []

    with pytest.raises(ConnectionError):
        extractor(metadata, object_store, sleep=delays.append).run(contract, FakeSource(ROWS, fail_reads=99))

    assert len(delays) == 5
    assert metadata.watermarks[("crm", "customers")] == T0


def test_a_rerun_of_the_same_window_is_identical(contract, object_store):
    metadata = FakeMetadata()
    window = Window(T0, NOW)
    first = extractor(metadata, object_store, chunk_size=2).run(contract, FakeSource(ROWS), window=window)
    before = {key: object_store.get(key) for key in first.files}

    again = extractor(metadata, object_store, chunk_size=2).run(contract, FakeSource(ROWS), window=window)

    assert again.batch_id == first.batch_id
    assert again.files == first.files
    assert {key: object_store.get(key) for key in again.files} == before
    assert object_store.list("") == sorted(first.files)


def test_a_resumed_attempt_continues_after_the_stored_cursor(contract, object_store):
    """§5.1: a retried API extraction re-reads only the pages after the last one it staged."""
    metadata = FakeMetadata()
    source = PagingSource([ROWS[0:2], ROWS[2:4], ROWS[4:5]], fail_on_page=1)

    result = extractor(metadata, object_store).run(contract, source, window=Window(T0, NOW))

    assert result.status == "COMMITTED"
    assert result.attempts == 2
    assert source.reads == [None, "p0"], "the retry continued after the staged page"
    assert result.rows == 5, "the adopted page's rows are counted too"
    assert len(result.files) == 3
    batch = metadata.batches[result.batch_id]
    assert batch["rows"] == 5
    assert batch["cursor"] == "p2"
    # Every row appears once: no page was read twice into the batch.
    rows = [row for key in result.files for row in pq.read_table(io.BytesIO(object_store.get(key))).to_pylist()]
    assert sorted(row["customer_id"] for row in rows) == [1, 2, 3, 4, 5]


def test_a_rerun_of_a_finished_batch_starts_from_the_beginning(contract, object_store):
    metadata = FakeMetadata()
    window = Window(T0, NOW)
    extractor(metadata, object_store).run(contract, PagingSource([ROWS[0:2], ROWS[2:5]]), window=window)

    again = PagingSource([ROWS[0:2], ROWS[2:5]])
    result = extractor(metadata, object_store).run(contract, again, window=window)

    assert again.reads == [None], "a finished batch is not resumed"
    assert result.rows == 5
    assert len(result.files) == 2


def test_a_plain_source_does_not_touch_the_cursor(contract, object_store):
    metadata = FakeMetadata()
    result = extractor(metadata, object_store).run(contract, FakeSource(ROWS), window=Window(T0, NOW))
    assert "cursor" not in metadata.batches[result.batch_id]


def test_crash_after_staging_before_on_cursor_discards_uncommitted_part(contract, object_store):
    class InterruptedPagingSource(PagingSource):
        def read(self, window, chunk_size):
            self.reads.append(self.cursor)
            start = int(self.cursor[1:]) + 1 if self.cursor else 0
            for index in range(start, len(self.pages)):
                yield self.pages[index]
                if index == 1 and self.fail_on_page == 1:
                    self.fail_on_page = None
                    raise ConnectionError("lost connection after stage before on_cursor")
                if self.on_cursor is not None:
                    self.on_cursor(f"p{index}")

    metadata = FakeMetadata()
    source = InterruptedPagingSource([ROWS[0:2], ROWS[2:4], ROWS[4:5]], fail_on_page=1)
    result = extractor(metadata, object_store).run(contract, source, window=Window(T0, NOW))

    assert result.status == "COMMITTED"
    assert result.attempts == 2
    assert source.reads == [None, "p0"]
    assert result.rows == 5
    rows = [row for key in result.files for row in pq.read_table(io.BytesIO(object_store.get(key))).to_pylist()]
    assert sorted(row["customer_id"] for row in rows) == [1, 2, 3, 4, 5]


def test_crash_after_checkpoint_before_db_cursor_resumes_cleanly(contract, object_store):
    class CrashBeforeCursorMetadata(FakeMetadata):
        def __init__(self) -> None:
            super().__init__()
            self._fail_once = True

        def set_cursor(self, batch_id, cursor):
            if self._fail_once and cursor == "p1":
                self._fail_once = False
                raise ConnectionError("lost metadata db before saving cursor")
            super().set_cursor(batch_id, cursor)

    metadata = CrashBeforeCursorMetadata()
    source = PagingSource([ROWS[0:2], ROWS[2:4], ROWS[4:5]])
    result = extractor(metadata, object_store).run(contract, source, window=Window(T0, NOW))

    assert result.status == "COMMITTED"
    assert result.attempts == 2
    assert source.reads == [None, "p1"]
    assert result.rows == 5
    rows = [row for key in result.files for row in pq.read_table(io.BytesIO(object_store.get(key))).to_pylist()]
    assert sorted(row["customer_id"] for row in rows) == [1, 2, 3, 4, 5]


def test_publish_retry_after_all_pages_staged_skips_rereading_and_avoids_duplicates(contract, object_store):
    metadata = FakeMetadata()
    source = PagingSource([ROWS[0:2], ROWS[2:5]])
    original_copy = object_store.copy
    failed_once = {"done": False}

    def fail_first_publish(src, dst):
        if not failed_once["done"] and "part-00001" in dst:
            failed_once["done"] = True
            raise ConnectionError("transient S3 error during publish")
        original_copy(src, dst)

    object_store.copy = fail_first_publish
    result = extractor(metadata, object_store).run(contract, source, window=Window(T0, NOW))

    assert result.status == "COMMITTED"
    assert result.attempts == 2
    assert source.reads == [None], "all pages were already staged before publish failed"
    assert result.rows == 5
    rows = [row for key in result.files for row in pq.read_table(io.BytesIO(object_store.get(key))).to_pylist()]
    assert sorted(row["customer_id"] for row in rows) == [1, 2, 3, 4, 5]


# --------------------------------------------------------------- CLI arguments


@pytest.mark.parametrize(
    "argv, message",
    [
        ([], "or pass --all"),
        (["--all", "crm.customers"], "or pass --all"),
        (["crm.customers", "--window-start", "2026-12-01T00:00:00Z"], "go together"),
        (
            ["crm.customers", "--window-start", "2026-12-02T00:00:00Z", "--window-end", "2026-12-01T00:00:00Z"],
            "must be before",
        ),
        (
            ["crm.customers", "--window-start", "2026-12-01T00:00:00", "--window-end", "2026-12-02T00:00:00Z"],
            "needs a time zone",
        ),
    ],
)
def test_cli_rejects_bad_arguments(argv, message, capsys):
    with pytest.raises(SystemExit):
        extract.main(argv)
    assert message in capsys.readouterr().err


def test_all_extracts_every_active_database_contract_and_skips_file_outbox_and_disabled():
    """File, outbox, and CDC-retired contracts (payments from M4) are excluded from --all (§3.3, §5.5)."""
    chosen = {contract.name for contract in extract.selected(None)}
    assert chosen == {"crm.customers", "policy.policies", "claims.claims"}


def test_naming_a_disabled_or_outbox_contract_is_refused(capsys):
    assert extract.main(["payment.payments"]) == 1
    assert "disabled from M4" in capsys.readouterr().err

    assert extract.main(["policy.policy_events"]) == 1
    assert "outbox stream contract" in capsys.readouterr().err

    chosen = {c.name for c in extract.selected(["payment.payments"], allow_disabled=True)}
    assert chosen == {"payment.payments"}


def test_naming_a_file_contract_points_to_the_file_job(capsys):
    assert extract.main(["external.country_region"]) == 1
    assert "python -m ingestion.external external.country_region" in capsys.readouterr().err
