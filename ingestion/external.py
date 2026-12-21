"""External file ingestion: landing zone -> Bronze (spec §5.5).

    uv run python -m ingestion.external --all
    uv run python -m ingestion.external external.country_region

A third party delivers files instead of exposing a database. This job is the third
ingestion pattern next to database extraction and CDC (§5.5):

1. list the delivered files under ``external/<dataset>/`` in the landing bucket;
2. identify each file by the SHA-256 of its content, so a re-delivery — even under another
   name — is recognised and skipped;
3. validate its format, header and column types against ``contracts/external/<dataset>.yaml``;
4. land a **valid** file in Bronze as one Parquet object at
   ``external/<dataset>/ingest_date=<d>/batch_id=<checksum[:16]>/`` with the standard
   metadata columns plus ``_source_file`` and ``_file_checksum``, then move the original to
   ``_archive/<dataset>/``;
5. move an **invalid** file to ``_rejected/<dataset>/`` with a ``.reason.json`` sidecar and
   never load part of it.

A file is loaded or rejected as a whole: validation runs over every row before the first
byte reaches Bronze. The ``batch_runs`` row of a file batch is what marks it ingested, so a
re-run of the job cannot load the same checksum twice; a file batch has no extraction window
and never moves a watermark.

Prints one JSON line per file, plus a summary line.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import logging
import sys
import time
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from ingestion import contracts, logs, metrics
from ingestion.bronze import FileBatchWriter
from ingestion.contracts import Contract, ContractError
from ingestion.metadata.store import BatchSpec, MetadataStore
from ingestion.objectstore import ObjectStore, S3ObjectStore

log = logging.getLogger("ingestion.external")

LANDING_ROOT = "external"
ARCHIVE_ROOT = "_archive"
REJECTED_ROOT = "_rejected"
REASON_SUFFIX = ".reason.json"
EXPECTED_SUFFIX = ".csv"
# A file batch has no window; the metadata table requires an end after its start.
WINDOW = timedelta(microseconds=1)
OUTCOMES = ("ingested", "duplicate", "rejected")


class FileRejected(ValueError):
    """The file is not acceptable as delivered. ``code`` is stable, the message is for people."""

    def __init__(self, code: str, message: str, *, row: int | None = None, column: str | None = None):
        super().__init__(message)
        self.code = code
        self.message = message
        self.row = row
        self.column = column

    def as_dict(self) -> dict[str, Any]:
        return {"code": self.code, "message": self.message, "row": self.row, "column": self.column}


@dataclass
class FileReport:
    """What happened to one delivered file."""

    dataset: str
    file: str
    checksum: str
    outcome: str  # ingested, duplicate, rejected
    rows: int = 0
    batch_id: str | None = None
    destination: str | None = None
    bytes: int = 0
    reason: dict[str, Any] | None = None


def _report_event(report: FileReport) -> dict[str, Any]:
    """Event fields for one file; keep only code, row and column from a rejection reason."""
    fields = asdict(report)
    if isinstance(fields.get("reason"), dict):
        fields["reason"] = {key: fields["reason"].get(key) for key in ("code", "row", "column")}
    return fields


def checksum_of(data: bytes) -> str:
    """§5.5 step 2: a file's identity is its content, not its name."""
    return hashlib.sha256(data).hexdigest()


def batch_id_for(checksum: str) -> str:
    return checksum[:16]


# ---------------------------------------------------------------- validation


def parse_file(contract: Contract, filename: str, data: bytes) -> list[dict[str, Any]]:
    """Validate a delivered CSV against its contract and return its rows.

    Rules: a ``.csv`` name, a UTF-8 body with a header, the contract's columns and no
    others, a value of the contract's type in every cell (``nullable: false`` cells must be
    present), and no repeated primary key inside the file. The first problem raises
    :class:`FileRejected`, so nothing of a bad file is ever landed.
    """
    if not filename.lower().endswith(EXPECTED_SUFFIX):
        raise FileRejected("unsupported_format", f"only {EXPECTED_SUFFIX} files are accepted, not {filename!r}")
    try:
        text = data.decode("utf-8-sig")
    except UnicodeDecodeError as exc:
        raise FileRejected("encoding", f"the file is not valid UTF-8: {exc}") from None

    reader = csv.DictReader(io.StringIO(text))
    header = reader.fieldnames
    if not header:
        raise FileRejected("empty_file", "the file has no header row")
    duplicates = sorted({name for name in header if header.count(name) > 1})
    expected = set(contract.column_names)
    missing = sorted(expected - set(header))
    unknown = sorted(set(header) - expected)
    if missing or unknown or duplicates:
        raise FileRejected(
            "header_mismatch",
            f"{contract.name} v{contract.version} expects {sorted(expected)}; "
            f"missing {missing}, unknown {unknown}, duplicate {duplicates}",
        )

    rows: list[dict[str, Any]] = []
    seen: dict[tuple[Any, ...], int] = {}
    for line, raw in enumerate(reader, start=2):  # line 1 is the header
        row = {column.name: _value(column, raw[column.name], line) for column in contract.columns}
        key = tuple(row[name] for name in contract.primary_key)
        if key in seen:
            raise FileRejected(
                "duplicate_key",
                f"primary key {key} also appears on line {seen[key]}",
                row=line,
                column=",".join(contract.primary_key),
            )
        seen[key] = line
        rows.append(row)
    if not rows:
        raise FileRejected("empty_file", "the file has a header but no data rows")
    return rows


def _parse_int(value: str, *, bits: int) -> int:
    parsed = int(value)
    limit = 1 << (bits - 1)
    if not -limit <= parsed < limit:
        raise ValueError(f"{parsed} is outside signed {bits}-bit integer range")
    return parsed


def _parse_decimal(value: str, precision: int | None, scale: int | None) -> Decimal:
    parsed = Decimal(value)
    if not parsed.is_finite():
        raise ValueError(f"{value!r} is not a finite decimal")
    if precision is None or scale is None:
        return parsed
    scaled = parsed.quantize(Decimal(10) ** -scale)
    if scaled != parsed:
        raise ValueError(f"{value!r} exceeds scale {scale}")
    if len(scaled.as_tuple().digits) > precision:
        raise ValueError(f"{value!r} exceeds decimal({precision},{scale})")
    return scaled


def _value(column: contracts.Column, text: str | None, line: int) -> Any:
    if text is None or text.strip() == "":
        if not column.nullable:
            raise FileRejected("missing_value", f"{column.name} is required but empty", row=line, column=column.name)
        return None
    text = text.strip()
    try:
        match column.type:
            case "integer":
                return _parse_int(text, bits=32)
            case "bigint":
                return _parse_int(text, bits=64)
            case "decimal":
                return _parse_decimal(text, column.precision, column.scale)
            case "boolean":
                lowered = text.casefold()
                if lowered in ("true", "t", "1", "yes"):
                    return True
                if lowered in ("false", "f", "0", "no"):
                    return False
                raise ValueError(f"{text!r} is not a boolean")
            case "date":
                return date.fromisoformat(text)
            case "timestamp":
                parsed = datetime.fromisoformat(text)
                return parsed.astimezone(UTC) if parsed.tzinfo else parsed.replace(tzinfo=UTC)
            case "json":
                json.loads(text)
                return text
            case "string":
                return text
    except (ValueError, InvalidOperation) as exc:
        raise FileRejected(
            "invalid_type", f"{column.name} expects {column.type}: {exc}", row=line, column=column.name
        ) from None
    raise FileRejected("invalid_type", f"{column.name} has unsupported type {column.type!r}", row=line)


# ---------------------------------------------------------------- the job


@dataclass
class ExternalFileIngestor:
    """Moves delivered files from the landing zone into Bronze, one contract at a time."""

    landing: ObjectStore
    bronze: ObjectStore
    metadata: MetadataStore
    now: datetime | None = None  # for tests; defaults to the clock

    def run(self, contract: Contract) -> list[FileReport]:
        """Processes the files waiting in the landing zone for ``contract``; returns one report per file."""
        if not contract.is_file:
            raise ContractError(f"{contract.name} is not a file contract (kind: file, §5.5)")
        prefix = f"{LANDING_ROOT}/{contract.source_entity}/"
        reports = []
        for key in self.landing.list(prefix):
            name = key.rsplit("/", 1)[1]
            if key == prefix or name.startswith("_"):
                continue  # a folder marker or a stray metadata object
            reports.append(self._ingest_one(contract, key, name))
        return reports

    # -------------------------------------------------- one file

    def _ingest_one(self, contract: Contract, key: str, name: str) -> FileReport:
        data = self.landing.get(key)
        checksum = checksum_of(data)
        batch_id = batch_id_for(checksum)
        report = FileReport(contract.source_entity, name, checksum, "duplicate", batch_id=batch_id)
        existing = self.metadata.batch(batch_id)
        if existing is not None and existing.status == "COMMITTED":
            report.destination = self._archive(contract, key, name)
            logs.event(log, "external_file", **_report_event(report))
            return report

        try:
            rows = parse_file(contract, name, data)
        except FileRejected as rejected:
            report.outcome = "rejected"
            report.reason = rejected.as_dict()
            report.destination = self._reject(contract, key, name, checksum, rejected)
            logs.event(log, "external_file", **_report_event(report))
            return report

        report.outcome = "ingested"
        ingested_at = self.now or datetime.now(UTC)
        spec = BatchSpec(
            batch_id=batch_id,
            source_system=contract.source_system,
            source_entity=contract.source_entity,
            window_start=ingested_at - WINDOW,
            window_end=ingested_at,
        )
        started = self.metadata.start(spec, contract_version=contract.version)
        writer = FileBatchWriter(
            self.bronze,
            contract,
            batch_id=batch_id,
            ingested_at=started.ingested_at,
            source_file=name,
            checksum=checksum,
        )
        try:
            writer.reset_staging()
            writer.stage(rows)
            files = writer.publish()
        except Exception as exc:  # any failure must leave the batch FAILED, never a half-loaded file
            self.metadata.fail(spec, f"{type(exc).__name__}: {exc}")
            raise
        self.metadata.commit(spec, row_count=writer.rows, files=files, bytes_written=writer.bytes, advance=False)
        report.rows = len(rows)
        report.bytes = writer.bytes
        report.destination = self._archive(contract, key, name)
        logs.event(log, "external_file", **_report_event(report))
        return report

    # -------------------------------------------------- landing zone moves

    def _archive(self, contract: Contract, key: str, name: str) -> str:
        target = f"{ARCHIVE_ROOT}/{contract.source_entity}/{name}"
        self._move(key, target)
        return target

    def _reject(self, contract: Contract, key: str, name: str, checksum: str, rejected: FileRejected) -> str:
        target = f"{REJECTED_ROOT}/{contract.source_entity}/{name}"
        sidecar = {
            "dataset": contract.name,
            "file": name,
            "checksum": checksum,
            "detected_at": (self.now or datetime.now(UTC)).isoformat(),
            **rejected.as_dict(),
        }
        self.landing.put(target + REASON_SUFFIX, (json.dumps(sidecar, indent=2) + "\n").encode())
        self._move(key, target)
        return target

    def _move(self, key: str, target: str) -> None:
        """Copy and then delete: the landing zone only ever loses a file it already copied."""
        self.landing.copy(key, target)
        self.landing.delete([key])


# ---------------------------------------------------------------- command line


def file_contracts(names: Iterable[str]) -> list[Contract]:
    """The file contracts to process: the named ones, or every ``kind: file`` one."""
    selected = list(names)
    found = []
    for name in selected or contracts.available():
        contract = contracts.load(name)
        if contract.is_file:
            found.append(contract)
        elif selected:
            raise ContractError(f"{name} is not a file contract; nothing to ingest")
    return found


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        prog="ingestion.external",
        description="Ingest delivered files from the landing zone into Bronze (§5.5).",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument("contracts", nargs="*", help="file contracts, e.g. external.country_region")
    parser.add_argument("--all", action="store_true", help="every contract with kind: file")
    parser.add_argument("--pipeline-run-id", help="the orchestrator's run id, logged with each file")
    args = parser.parse_args(argv)
    if not args.contracts and not args.all:
        parser.error("name a contract or pass --all")

    logs.configure()
    try:
        selected = file_contracts(args.contracts)
        if not selected:
            print("no file contracts to ingest", file=sys.stderr)
            return 0
        landing = S3ObjectStore.from_env("landing")
        bronze = S3ObjectStore.from_env("bronze")
        per_contract: list[tuple[Contract, list[FileReport], float]] = []
        with MetadataStore() as metadata:
            ingestor = ExternalFileIngestor(landing, bronze, metadata)
            for contract in selected:
                began = time.monotonic()
                with logs.bind(
                    pipeline=metrics.pipeline_name("external", contract.source_entity),
                    entity=contract.source_entity,
                    run_id=args.pipeline_run_id,
                    pipeline_run_id=args.pipeline_run_id,
                ):
                    contract_reports = ingestor.run(contract)
                per_contract.append((contract, contract_reports, round(time.monotonic() - began, 3)))
    except ContractError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    reports = [report for _, contract_reports, _ in per_contract for report in contract_reports]
    for report in reports:
        print(json.dumps(asdict(report), default=str))
    for contract, contract_reports, duration_s in per_contract:
        ingested = [r for r in contract_reports if r.outcome == "ingested"]
        metrics.record_extraction(
            source=contract.source_system,
            entity=contract.source_entity,
            pipeline=metrics.pipeline_name("external", contract.source_entity),
            records=sum(r.rows for r in ingested),
            bytes_written=sum(r.bytes for r in ingested),
            duration_s=duration_s,
            success=not any(r.outcome == "rejected" for r in contract_reports),
        )
    counts = {outcome: sum(1 for r in reports if r.outcome == outcome) for outcome in OUTCOMES}
    summary = ", ".join(f"{counts[outcome]} {outcome}" for outcome in OUTCOMES)
    print(f"files: {len(reports)} ({summary})")
    return 0 if counts["rejected"] == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
