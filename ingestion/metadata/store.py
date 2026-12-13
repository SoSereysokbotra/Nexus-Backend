"""Read and write the platform's metadata (spec §5.1, §8.6).

Every state change of a batch goes through here, so the guarantees §5.1 promises are
enforced in one place:

* a batch is registered ``RUNNING`` before any Bronze file exists;
* it is only ``COMMITTED`` together with its row count and file list, and the watermark
  advances in that same transaction — after that the batch is visible and replayable;
* the watermark means "everything before it is in Bronze": it only moves over a window that
  joins up with it, never backwards, and a replay of a window in the middle of history or
  beyond a gap leaves it alone (see :meth:`MetadataStore.advance_watermark`);
* a failed attempt is recorded and the watermark is not touched;
* re-running the same window reuses the batch id, so the row is updated, never duplicated.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import psycopg
from psycopg.types.json import Jsonb

from ingestion.metadata.schema import Connection

STATUSES = ("RUNNING", "COMMITTED", "FAILED")
# Where the history of every entity starts. Only a window starting here can create the
# first watermark of an entity: a window starting later would leave older rows unextracted.
HISTORY_START = datetime(1970, 1, 1, tzinfo=UTC)


@dataclass(frozen=True)
class BatchSpec:
    """The identity of one extraction window (deterministic, ADR-006)."""

    batch_id: str
    source_system: str
    source_entity: str
    window_start: datetime
    window_end: datetime


@dataclass(frozen=True)
class BatchStart:
    """What a (re)started batch needs from its registration."""

    attempt: int
    # Fixed by the first attempt (see batch_runs.ingested_at): every retry and re-run of the
    # window stamps the same _ingested_at and lands in the same ingest_date folder.
    ingested_at: datetime


@dataclass(frozen=True)
class BatchRun:
    batch_id: str
    status: str
    attempt: int
    row_count: int | None
    files: list[str] | None
    finished_at: datetime | None
    ingested_at: datetime
    bytes: int | None = None


_BATCH_COLUMNS = "batch_id, status, attempt, row_count, files, finished_at, ingested_at, bytes"


class MetadataStore:
    """Use as a context manager; one connection, committed per call.

    The connection must be in autocommit mode. Otherwise a plain read opens an implicit
    transaction, every later ``with transaction()`` becomes a mere savepoint inside it, and
    closing the connection rolls back "committed" batches and watermarks.
    """

    def __init__(self, conn: psycopg.Connection | None = None):
        if conn is not None and not conn.autocommit:
            raise ValueError("MetadataStore needs an autocommit connection")
        self._conn = conn or Connection.from_env().connect("app", autocommit=True)
        self._owns = conn is None

    def __enter__(self) -> MetadataStore:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def close(self) -> None:
        if self._owns:
            self._conn.close()

    # ------------------------------------------------------------ watermarks

    def watermark(self, source_system: str, source_entity: str) -> datetime | None:
        row = self._conn.execute(
            "SELECT last_watermark FROM ingestion_watermarks WHERE source_system = %s AND source_entity = %s",
            (source_system, source_entity),
        ).fetchone()
        return row[0] if row else None

    def advance_watermark(
        self, source_system: str, source_entity: str, window_start: datetime, window_end: datetime
    ) -> bool:
        """Move the watermark to ``window_end`` if the window joins up with it; returns whether it moved.

        * No watermark yet: only a window from :data:`HISTORY_START` creates one.
        * Otherwise the window must start at or before the watermark (an incremental run starts
          one overlap before it) and end after it. A replay inside history, or one that would
          leave a gap, lands its batch but keeps the watermark, so the next incremental run
          still extracts everything after the last contiguous point. It never goes backwards.
        """
        with self._conn.transaction():
            moved = self._conn.execute(
                """
                UPDATE ingestion_watermarks
                   SET last_watermark = %(end)s, updated_at = now()
                 WHERE source_system = %(system)s AND source_entity = %(entity)s
                   AND last_watermark >= %(start)s AND last_watermark < %(end)s
                """,
                {"system": source_system, "entity": source_entity, "start": window_start, "end": window_end},
            ).rowcount
            if moved or window_start > HISTORY_START:
                return bool(moved)
            return (
                self._conn.execute(
                    """
                INSERT INTO ingestion_watermarks (source_system, source_entity, last_watermark)
                VALUES (%s, %s, %s)
                ON CONFLICT (source_system, source_entity) DO NOTHING
                """,
                    (source_system, source_entity, window_end),
                ).rowcount
                == 1
            )

    # ------------------------------------------------------------ batch runs

    def start(
        self, spec: BatchSpec, *, contract_version: int | None = None, pipeline_run_id: str | None = None
    ) -> BatchStart:
        """Register (or re-register) the batch as RUNNING.

        Re-running the same window is normal (§5.1): the batch id is the same, so the row is
        reset to RUNNING and the attempt counter goes up. ``ingested_at`` is never reset.
        """
        with self._conn.transaction():
            row = self._conn.execute(
                """
                INSERT INTO batch_runs AS b
                    (batch_id, source_system, source_entity, window_start, window_end, status,
                     contract_version, pipeline_run_id)
                VALUES (%s, %s, %s, %s, %s, 'RUNNING', %s, %s)
                ON CONFLICT (batch_id) DO UPDATE
                   SET status = 'RUNNING', started_at = now(), finished_at = NULL,
                       row_count = NULL, bytes = NULL, files = NULL, error = NULL,
                       attempt = b.attempt + 1,
                       contract_version = EXCLUDED.contract_version,
                       pipeline_run_id = COALESCE(EXCLUDED.pipeline_run_id, b.pipeline_run_id)
                RETURNING attempt, ingested_at
                """,
                (
                    spec.batch_id,
                    spec.source_system,
                    spec.source_entity,
                    spec.window_start,
                    spec.window_end,
                    contract_version,
                    pipeline_run_id,
                ),
            ).fetchone()
        return BatchStart(attempt=int(row[0]), ingested_at=row[1])

    def commit(
        self, spec: BatchSpec, *, row_count: int, files: list[str], bytes_written: int = 0, advance: bool = True
    ) -> None:
        """Mark the batch COMMITTED and advance the watermark, in one transaction (§5.1 steps 7-8).

        ``advance=False`` is for a batch that has no extraction window: a delivered file
        (§5.5) is complete when it arrives, so it must not move a watermark.
        """
        with self._conn.transaction():
            updated = self._conn.execute(
                """
                UPDATE batch_runs
                   SET status = 'COMMITTED', finished_at = now(), row_count = %s, bytes = %s,
                       files = %s, error = NULL
                 WHERE batch_id = %s AND status = 'RUNNING'
                """,
                (row_count, bytes_written, Jsonb(files), spec.batch_id),
            ).rowcount
            if updated != 1:
                raise RuntimeError(f"batch {spec.batch_id} is not RUNNING; refusing to commit it")
            if advance:
                self.advance_watermark(spec.source_system, spec.source_entity, spec.window_start, spec.window_end)

    def fail(self, spec: BatchSpec, error: str) -> None:
        """Record a failed attempt. The watermark stays where the last COMMITTED batch left it."""
        with self._conn.transaction():
            self._conn.execute(
                """
                UPDATE batch_runs SET status = 'FAILED', finished_at = now(), error = %s
                 WHERE batch_id = %s
                """,
                (error[:2000], spec.batch_id),
            )

    def set_cursor(self, batch_id: str, cursor: str | None) -> None:
        """Store the last page cursor, so a retried run resumes instead of starting over (§5.1)."""
        with self._conn.transaction():
            self._conn.execute("UPDATE batch_runs SET cursor = %s WHERE batch_id = %s", (cursor, batch_id))

    def resume_cursor(self, batch_id: str) -> str | None:
        row = self._conn.execute("SELECT cursor FROM batch_runs WHERE batch_id = %s", (batch_id,)).fetchone()
        return row[0] if row else None

    def batch(self, batch_id: str) -> BatchRun | None:
        row = self._conn.execute(f"SELECT {_BATCH_COLUMNS} FROM batch_runs WHERE batch_id = %s", (batch_id,)).fetchone()
        return BatchRun(*row) if row else None

    def committed_batches(self, source_system: str, source_entity: str) -> list[BatchRun]:
        """Committed batches, oldest window first: what a Silver run has to process (§7.2)."""
        rows = self._conn.execute(
            f"""
            SELECT {_BATCH_COLUMNS} FROM batch_runs
             WHERE source_system = %s AND source_entity = %s AND status = 'COMMITTED'
             ORDER BY window_start, window_end
            """,
            (source_system, source_entity),
        ).fetchall()
        return [BatchRun(*row) for row in rows]

    # ------------------------------------------------------------ DQ results

    def record_dq(
        self,
        *,
        run_id: str,
        source_system: str,
        source_entity: str,
        rule_id: str,
        severity: str,
        passed: int,
        failed: int,
        details: dict[str, Any] | None = None,
    ) -> None:
        if severity not in ("error", "warn"):
            raise ValueError(f"severity must be 'error' or 'warn', not {severity!r}")
        with self._conn.transaction():
            self._conn.execute(
                """
                INSERT INTO dq_results
                    (run_id, source_system, source_entity, rule_id, severity, passed_count, failed_count, details)
                VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT (run_id, source_system, source_entity, rule_id) DO UPDATE
                   SET severity = EXCLUDED.severity, passed_count = EXCLUDED.passed_count,
                       failed_count = EXCLUDED.failed_count, details = EXCLUDED.details, checked_at = now()
                """,
                (
                    run_id,
                    source_system,
                    source_entity,
                    rule_id,
                    severity,
                    passed,
                    failed,
                    Jsonb(details) if details is not None else None,
                ),
            )
