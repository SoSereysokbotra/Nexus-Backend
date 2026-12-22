"""Incremental batch extraction, source -> Bronze (spec §5.1).

    uv run python -m ingestion.extract --all                 # every contract, from its watermark
    uv run python -m ingestion.extract crm.customers claims.claims
    uv run python -m ingestion.extract payment.payments \\
        --window-start 2026-12-01T00:00:00Z --window-end 2026-12-02T00:00:00Z   # replay one window

Per contract and run (§5.1):
 1. read last_watermark from platform_meta;
 2. window = [last_watermark - overlap, extraction_start), extraction_start from the source's clock;
 3. batch_id = sha256(source|entity|window_start|window_end)[:16];
 4. register the batch RUNNING;
 5-6. stream the window in chunks into _staging/<batch_id>/ as Parquet with the metadata columns;
 7. move the files to the final path and mark the batch COMMITTED with its manifest;
 8. advance the watermark to window_end, in the same transaction as 7;
 9. log the batch metrics (rows, bytes, duration, lag) as one JSON line.

A failure before 7 leaves no committed batch and the watermark unchanged. Connection errors
are retried 5 times with exponential backoff and full jitter; after that the run fails
(Airflow's retry policy takes over from M5). Prints one JSON summary line per contract.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import random
import sys
import time
from collections.abc import Callable
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime, timedelta

import httpx
import psycopg
from botocore.exceptions import ConnectionClosedError, ConnectTimeoutError, EndpointConnectionError, ReadTimeoutError
from pymongo.errors import ConnectionFailure

from ingestion import contracts, drift, logs, metrics, sources
from ingestion.bronze import BatchWriter, staging_prefix
from ingestion.contracts import Contract
from ingestion.metadata.store import HISTORY_START, BatchSpec, MetadataStore
from ingestion.objectstore import ObjectStore, S3ObjectStore
from ingestion.sources import Source, Window

log = logging.getLogger("ingestion.extract")

DEFAULT_OVERLAP = timedelta(minutes=5)
DEFAULT_CHUNK_SIZE = 50_000
# The first run of an entity has no watermark: it extracts everything up to now.
FIRST_WINDOW_START = HISTORY_START
RETRIES = 5
BACKOFF_BASE_S = 1.0
BACKOFF_CAP_S = 30.0

RETRYABLE = (
    psycopg.OperationalError,
    ConnectionFailure,
    # A resumable source (the Claims API) re-raises transport errors so the attempt restarts,
    # this time continuing from the last written page.
    httpx.TransportError,
    EndpointConnectionError,
    ConnectionClosedError,
    ConnectTimeoutError,
    ReadTimeoutError,
    ConnectionError,
)


def plan_window(
    last_watermark: datetime | None, extraction_start: datetime, overlap: timedelta = DEFAULT_OVERLAP
) -> Window | None:
    """§5.1 step 2. ``None`` when there is nothing to extract (the window would be empty)."""
    start = FIRST_WINDOW_START if last_watermark is None else last_watermark - overlap
    start, end = _as_utc(start), _as_utc(extraction_start)
    return Window(start, end) if start < end else None


def batch_id(source_system: str, source_entity: str, window: Window) -> str:
    """§5.1 step 3 (ADR-006). Bounds are written as UTC ISO-8601 with microseconds."""
    key = "|".join((source_system, source_entity, _iso(window.start), _iso(window.end)))
    return hashlib.sha256(key.encode()).hexdigest()[:16]


def backoff(retry: int, rand: Callable[[float, float], float] = random.uniform) -> float:
    """Full jitter: a random delay up to base * 2^retry, capped."""
    return rand(0.0, min(BACKOFF_CAP_S, BACKOFF_BASE_S * 2**retry))


@dataclass
class Result:
    contract: str
    status: str  # COMMITTED, SKIPPED or FAILED
    batch_id: str | None = None
    window_start: str | None = None
    window_end: str | None = None
    rows: int = 0
    bytes: int = 0
    files: list[str] = field(default_factory=list)
    attempts: int = 0
    duration_s: float = 0.0
    lag_s: float | None = None  # commit time minus window end: how stale the newest data can be
    error: str | None = None

    def json(self) -> str:
        return json.dumps(asdict(self), separators=(",", ":"))


class Extractor:
    def __init__(
        self,
        metadata: MetadataStore,
        objects: ObjectStore,
        *,
        chunk_size: int = DEFAULT_CHUNK_SIZE,
        overlap: timedelta = DEFAULT_OVERLAP,
        retries: int = RETRIES,
        sleep: Callable[[float], None] = time.sleep,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        if chunk_size < 1:
            raise ValueError("chunk_size must be positive")
        self.metadata = metadata
        self.objects = objects
        self.chunk_size = chunk_size
        self.overlap = overlap
        self.retries = retries
        self._sleep = sleep
        self._monotonic = monotonic

    def run(
        self, contract: Contract, source: Source, *, window: Window | None = None, pipeline_run_id: str | None = None
    ) -> Result:
        """Extract one window (from the watermark, or the given one for a replay)."""
        began = self._monotonic()
        result = Result(contract.name, "FAILED")
        with logs.bind(
            pipeline=metrics.pipeline_name("extract", contract.name),
            entity=contract.source_entity,
            run_id=pipeline_run_id,
            pipeline_run_id=pipeline_run_id,
        ):
            for retry in range(self.retries + 1):
                try:
                    if window is None:
                        window = plan_window(
                            self.metadata.watermark(contract.source_system, contract.source_entity),
                            source.now(),
                            self.overlap,
                        )
                        if window is None:
                            result.status = "SKIPPED"
                            break
                    result.attempts += 1
                    self._attempt(contract, source, window, pipeline_run_id, result)
                    break
                except RETRYABLE as err:
                    if retry == self.retries:
                        raise
                    delay = backoff(retry)
                    with logs.bind(batch_id=result.batch_id):
                        log.warning(
                            "%s: connection error (%s); retry %d/%d in %.1fs",
                            contract.name,
                            err,
                            retry + 1,
                            self.retries,
                            delay,
                        )
                    self._sleep(delay)
            result.duration_s = round(self._monotonic() - began, 3)
            logs.event(
                log,
                "bronze_batch",
                **{k: v for k, v in asdict(result).items() if k != "files"},
            )
        if result.status in ("COMMITTED", "SKIPPED"):
            metrics.record_extraction(
                source=contract.source_system,
                entity=contract.source_entity,
                pipeline=metrics.pipeline_name("extract", contract.name),
                records=result.rows,
                bytes_written=result.bytes,
                duration_s=result.duration_s,
                retries=getattr(source, "retry_counts", None),
            )
        return result

    def _attempt(
        self, contract: Contract, source: Source, window: Window, pipeline_run_id: str | None, result: Result
    ) -> None:
        spec = BatchSpec(
            batch_id(contract.source_system, contract.source_entity, window),
            contract.source_system,
            contract.source_entity,
            window.start,
            window.end,
        )
        result.batch_id, result.window_start, result.window_end = spec.batch_id, _iso(window.start), _iso(window.end)
        started = self.metadata.start(spec, contract_version=contract.version, pipeline_run_id=pipeline_run_id)
        with logs.bind(batch_id=spec.batch_id):
            try:
                check_schema(contract, source)
                writer = BatchWriter(self.objects, contract, spec.batch_id, started.ingested_at)
                complete = self._prepare(source, spec, writer)
                if not complete:
                    for chunk in source.read(window, self.chunk_size):
                        writer.stage(chunk)
                    if isinstance(source, sources.Resumable):
                        _write_checkpoint(
                            self.objects,
                            spec.batch_id,
                            cursor=self.metadata.resume_cursor(spec.batch_id),
                            parts=len(writer.staged),
                            complete=True,
                        )
                files = writer.publish()
                self.metadata.commit(spec, row_count=writer.rows, files=files, bytes_written=writer.bytes)
            except BaseException as err:
                # Includes KeyboardInterrupt. A hard kill skips this, which is also safe: the batch
                # stays RUNNING (never COMMITTED) and the watermark does not move.
                try:
                    self.metadata.fail(spec, f"{type(err).__name__}: {err}")
                except Exception:
                    log.exception("%s: could not record the failure of batch %s", contract.name, spec.batch_id)
                raise
        result.status, result.rows, result.bytes, result.files = "COMMITTED", writer.rows, writer.bytes, files
        result.lag_s = round((datetime.now(UTC) - window.end).total_seconds(), 3)

    def _prepare(self, source: Source, spec: BatchSpec, writer: BatchWriter) -> bool:
        """Gets staging and the source ready for this attempt (§5.1 API extraction).

        A plain source rewrites the batch from the beginning, so staging is cleared. A resumable
        source checks the staging checkpoint so only already-checkpointed parts are adopted and
        trailing uncommitted parts from a partial failure are discarded; if all pages were already
        staged before a publish/commit failure, reading is skipped. Returns whether reading is
        already complete.
        """
        if not isinstance(source, sources.Resumable):
            writer.reset_staging()
            return False
        checkpoint = _read_checkpoint(self.objects, spec.batch_id)
        cursor: str | None = None
        resumed = False
        if checkpoint is not None:
            parts = checkpoint.get("parts")
            if isinstance(parts, int) and not isinstance(parts, bool):
                if checkpoint.get("complete") and (parts == 0 or writer.adopt_staging(expected_parts=parts)):
                    if parts == 0:
                        writer.reset_staging()
                    return True
                ckpt_cursor = checkpoint.get("cursor")
                if isinstance(ckpt_cursor, str) and writer.adopt_staging(expected_parts=parts):
                    cursor = ckpt_cursor
                    resumed = True
                    if self.metadata.resume_cursor(spec.batch_id) != cursor:
                        self.metadata.set_cursor(spec.batch_id, cursor)
        if not resumed:
            self.metadata.set_cursor(spec.batch_id, None)
            writer.reset_staging()
        source.resume(cursor if resumed else None)

        def save_cursor(value: str) -> None:
            _write_checkpoint(self.objects, spec.batch_id, cursor=value, parts=len(writer.staged), complete=False)
            self.metadata.set_cursor(spec.batch_id, value)

        source.on_cursor = save_cursor
        if resumed:
            log.info("%s: resuming batch %s after its stored cursor", spec.source_entity, spec.batch_id)
        return False


def check_schema(contract: Contract, source: Source) -> drift.Report | None:
    """Compare a table source's live columns with the contract before reading (§11, M6 F8).

    Pushes the drift counts (zeros when clean, so the alerts clear), logs any drift, and raises
    :class:`drift.SchemaDriftError` on a breaking change, before anything is written: the batch
    is FAILED and the watermark stays. Optional columns the source dropped are read as NULL.
    """
    if not isinstance(source, sources.PostgresSource):
        return None
    report = drift.compare(contract, source.source_columns())
    metrics.record_schema_drift(source=contract.source_system, entity=contract.source_entity, counts=report.counts())
    if report.changes:
        logs.event(
            log,
            "schema_drift",
            log_level=logging.ERROR if report.breaking else logging.WARNING,
            contract=contract.name,
            counts=report.counts(),
            changes=[asdict(change) for change in report.changes],
        )
    if report.breaking:
        raise drift.SchemaDriftError(report.summary())
    source.null_columns = report.null_columns
    return report


_CHECKPOINT_FILE = "_checkpoint.json"


def _checkpoint_key(batch_id_value: str) -> str:
    return staging_prefix(batch_id_value) + _CHECKPOINT_FILE


def _read_checkpoint(objects: ObjectStore, batch_id_value: str) -> dict[str, object] | None:
    key = _checkpoint_key(batch_id_value)
    if key not in objects.list(staging_prefix(batch_id_value)):
        return None
    try:
        loaded = json.loads(objects.get(key).decode())
    except (ValueError, UnicodeDecodeError):
        return None
    return loaded if isinstance(loaded, dict) else None


def _write_checkpoint(
    objects: ObjectStore, batch_id_value: str, *, cursor: str | None, parts: int, complete: bool
) -> None:
    payload = json.dumps({"cursor": cursor, "parts": parts, "complete": complete}, separators=(",", ":")).encode()
    objects.put(_checkpoint_key(batch_id_value), payload)


def _as_utc(value: datetime) -> datetime:
    """The same instant in UTC; a naive datetime is refused rather than guessed."""
    if value.tzinfo is None:
        raise ValueError(f"{value!r} has no time zone")
    return value.astimezone(UTC)


def _iso(value: datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


def _parse_instant(text: str) -> datetime:
    value = datetime.fromisoformat(text.replace("Z", "+00:00"))
    if value.tzinfo is None:
        raise argparse.ArgumentTypeError(f"{text!r} needs a time zone, e.g. 2026-12-01T00:00:00Z")
    return value.astimezone(UTC)


def selected(names: list[str] | None, *, allow_disabled: bool = False) -> list[contracts.Contract]:
    """The contracts to extract: the named ones, or (``None``) every active batch contract.

    File (§5.5) and outbox contracts have no batch database extractor. From M4, contracts with
    ``batch_enabled: false`` (such as ``payment.payments``, owned by Debezium CDC per §3.3) are
    excluded from ``--all`` and refused unless ``--allow-disabled`` is explicitly passed.
    """
    if names is None:
        return [
            contract
            for contract in map(contracts.load, contracts.available())
            if contract.kind not in ("file", "outbox") and contract.batch_enabled
        ]
    loaded = [contracts.load(name) for name in names]
    for contract in loaded:
        if contract.kind == "file":
            raise contracts.ContractError(
                f"{contract.name} is a file contract; load it with: python -m ingestion.external {contract.name}"
            )
        if contract.kind == "outbox":
            raise contracts.ContractError(
                f"{contract.name} is an outbox stream contract; captured by Debezium and stream_policy_events"
            )
        if not contract.batch_enabled and not allow_disabled:
            raise contracts.ContractError(
                f"{contract.name} batch extraction is disabled from M4 (owned by Debezium CDC, spec §3.3); "
                "pass --allow-disabled only for isolated historical replay"
            )
    return loaded


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="ingestion.extract", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("contracts", nargs="*", help="contract names, e.g. crm.customers")
    parser.add_argument("--all", action="store_true", help="every contract in contracts/")
    parser.add_argument("--window-start", type=_parse_instant, help="replay: window start (inclusive)")
    parser.add_argument("--window-end", type=_parse_instant, help="replay: window end (exclusive)")
    parser.add_argument("--chunk-size", type=int, default=DEFAULT_CHUNK_SIZE, help="rows per Parquet file")
    parser.add_argument("--overlap-minutes", type=float, default=DEFAULT_OVERLAP.total_seconds() / 60)
    parser.add_argument("--pipeline-run-id", help="the orchestrator's run id, stored with the batch")
    parser.add_argument(
        "--allow-disabled",
        action="store_true",
        help="allow explicit extraction of a contract retired from batch (e.g. payment.payments M1-M3 replay)",
    )
    args = parser.parse_args(argv)

    if args.all == bool(args.contracts):
        parser.error("name the contracts to extract, or pass --all")
    if (args.window_start is None) != (args.window_end is None):
        parser.error("--window-start and --window-end go together")
    replay = None
    if args.window_start is not None:
        if args.window_start >= args.window_end:
            parser.error("--window-start must be before --window-end")
        replay = Window(args.window_start, args.window_end)

    logs.configure()
    sources.load_env()
    try:
        loaded = selected(None if args.all else args.contracts, allow_disabled=args.allow_disabled)
        objects = S3ObjectStore.bronze_from_env()
        metadata = MetadataStore()
    except (contracts.ContractError, sources.ConfigError, psycopg.Error, RuntimeError) as err:
        print(f"error: {err}", file=sys.stderr)
        return 1

    failed = False
    with metadata:
        extractor = Extractor(
            metadata, objects, chunk_size=args.chunk_size, overlap=timedelta(minutes=args.overlap_minutes)
        )
        for contract in loaded:
            # A source that cannot be set up fails its own contract, not the ones after it.
            source = None
            try:
                source = sources.for_contract(contract)
                result = extractor.run(contract, source, window=replay, pipeline_run_id=args.pipeline_run_id)
            except Exception as err:
                log.exception("%s: extraction failed", contract.name)
                result = Result(contract.name, "FAILED", error=f"{type(err).__name__}: {err}")
                failed = True
            finally:
                if isinstance(source, (sources.MongoSource, sources.ClaimsApiSource)):
                    source.close()
            print(result.json(), flush=True)
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
