"""Land one batch in Bronze: Parquet, metadata columns, staging, then commit (spec §5.1, §6).

Layout in the Bronze bucket (§6.1)::

    _staging/<batch_id>/part-00000.parquet                         written first (step 6)
    <source>/<entity>/ingest_date=<d>/batch_id=<id>/part-*.parquet   after the commit (step 7)

Nothing here decides *what* is extracted; the extractor streams rows in and the writer adds
the Bronze metadata (§6.3) and does no business transformation.

Determinism (ADR-006, M1 acceptance "re-running the same window produces identical Bronze"):
the batch id, ``_ingested_at`` (fixed by the batch's first attempt) and the row order are
the same on every re-run, and so are the file names and the Parquet bytes.
"""

from __future__ import annotations

import hashlib
import io
import json
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass, field
from datetime import UTC, date, datetime
from decimal import Decimal
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

from ingestion.contracts import BRONZE_METADATA_COLUMNS, RAW_DOCUMENT_COLUMN, Column, Contract
from ingestion.objectstore import ObjectStore

STAGING_PREFIX = "_staging"
BATCH_OP = "upsert"  # §6.3: batch rows are upserts; CDC uses c/u/d/r
PARQUET_COMPRESSION = "zstd"
# §5.5: a row from a delivered file also records which file it came from.
FILE_METADATA_COLUMNS = ("_source_file", "_file_checksum")

_EPOCH = datetime(1970, 1, 1, tzinfo=UTC)

_METADATA_TYPES: dict[str, pa.DataType] = {
    "_record_id": pa.string(),
    "_source_system": pa.string(),
    "_source_entity": pa.string(),
    "_batch_id": pa.string(),
    "_ingested_at": pa.timestamp("us", tz="UTC"),
    "_source_version": pa.int64(),
    "_op": pa.string(),
    "_contract_version": pa.int32(),
}
assert tuple(_METADATA_TYPES) == BRONZE_METADATA_COLUMNS


def arrow_type(column: Column) -> pa.DataType:
    """The Parquet type of a contract column. ``json`` is stored as its text."""
    match column.type:
        case "bigint":
            return pa.int64()
        case "integer":
            return pa.int32()
        case "string" | "json":
            return pa.string()
        case "boolean":
            return pa.bool_()
        case "decimal":
            return pa.decimal128(column.precision, column.scale)
        case "date":
            return pa.date32()
        case "timestamp":
            return pa.timestamp("us", tz="UTC")
    raise ValueError(f"no Arrow type for contract type {column.type!r}")


def bronze_schema(contract: Contract) -> pa.Schema:
    """Source columns (all, or the promoted keys of a document source), then ``_raw_document``
    for a document source, then the §6.3 metadata columns.

    Source columns are always nullable here, whatever the contract says: Bronze lands what
    the source holds, and a NULL the contract forbids is a finding for the quality checks
    (§8), not a reason to lose the batch. A value of the wrong *type* still fails the batch.
    """
    fields = [pa.field(column.name, arrow_type(column), nullable=True) for column in contract.bronze_columns]
    if contract.is_document:
        fields.append(pa.field(RAW_DOCUMENT_COLUMN, pa.string(), nullable=False))
    fields.extend(pa.field(name, kind, nullable=False) for name, kind in _METADATA_TYPES.items())
    return pa.schema(fields, metadata={"edl.contract": contract.name, "edl.contract_version": str(contract.version)})


def file_bronze_schema(contract: Contract) -> pa.Schema:
    """A file's Bronze schema: the standard one, then ``_source_file`` and ``_file_checksum``."""
    base = bronze_schema(contract)
    fields = list(base) + [pa.field(name, pa.string(), nullable=False) for name in FILE_METADATA_COLUMNS]
    return pa.schema(fields, metadata=base.metadata)


def source_version(watermark_value: datetime) -> int:
    """§5.3 for batch rows: ``updated_at`` in microseconds since the epoch (UTC).

    An integer, so it orders the same way as a CDC log position does and Silver can guard
    its MERGE with ``src._source_version > tgt._source_version`` (§7.1).
    """
    if watermark_value.tzinfo is None:
        raise ValueError(f"watermark value {watermark_value!r} has no time zone")
    delta = watermark_value - _EPOCH
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def record_id(source_system: str, source_entity: str, primary_key: Iterable[Any], version: int) -> str:
    """§5.3: ``sha256(source_system | entity | primary_key | source_version)``, hex.

    A composite key joins its parts with ``,``. Equal ids mean the same version of the same
    record, which is what Silver deduplicates on.
    """
    key = ",".join(str(part) for part in primary_key)
    return hashlib.sha256(f"{source_system}|{source_entity}|{key}|{version}".encode()).hexdigest()


def final_prefix(contract: Contract, ingested_at: datetime, batch_id: str) -> str:
    ingest_date: date = ingested_at.astimezone(UTC).date()
    return (
        f"{contract.source_system}/{contract.source_entity}/ingest_date={ingest_date.isoformat()}/batch_id={batch_id}/"
    )


def staging_prefix(batch_id: str) -> str:
    return f"{STAGING_PREFIX}/{batch_id}/"


def _part_name(index: int) -> str:
    return f"part-{index:05d}.parquet"


def _cell(column: Column, value: Any) -> Any:
    if column.type == "json" and value is not None and not isinstance(value, str):
        return json.dumps(value, sort_keys=False, default=str, ensure_ascii=False)
    if column.type == "decimal" and isinstance(value, (int, float, str)):
        return Decimal(str(value))
    return value


@dataclass
class BatchWriter:
    """Stages the chunks of one batch and then publishes them as the batch's files.

    ``rows`` passed to :meth:`stage` are mappings of contract column name to value (plus
    ``_raw_document`` for a document source), in the extraction order.
    """

    store: ObjectStore
    contract: Contract
    batch_id: str
    ingested_at: datetime
    schema: pa.Schema = field(init=False)
    staged: list[str] = field(init=False, default_factory=list)
    rows: int = field(init=False, default=0)
    bytes: int = field(init=False, default=0)

    def __post_init__(self) -> None:
        if self.ingested_at.tzinfo is None:
            raise ValueError("ingested_at must be timezone-aware")
        self.schema = bronze_schema(self.contract)

    def reset_staging(self) -> None:
        """Remove what an earlier, interrupted attempt of this batch left in staging."""
        leftovers = self.store.list(staging_prefix(self.batch_id))
        if leftovers:
            self.store.delete(leftovers)

    def adopt_staging(self, *, expected_parts: int | None = None) -> bool:
        """Carry on a batch whose earlier attempt was interrupted, instead of starting over.

        Used with a resumable source (an API that pages, §5.1): the files of the pages that were
        already checkpointed stay (any trailing uncommitted parts past ``expected_parts`` are
        discarded), their rows and bytes are counted from the files themselves, and :meth:`stage`
        continues the part numbering after them. Returns False, and changes nothing, when there
        is nothing to continue.
        """
        keys = [key for key in self.store.list(staging_prefix(self.batch_id)) if key.endswith(".parquet")]
        if expected_parts is not None:
            if len(keys) < expected_parts:
                return False
            extra = keys[expected_parts:]
            if extra:
                self.store.delete(extra)
            keys = keys[:expected_parts]
        if not keys:
            return False
        for key in keys:
            data = self.store.get(key)
            self.rows += pq.read_metadata(io.BytesIO(data)).num_rows
            self.bytes += len(data)
        self.staged = keys
        return True

    def stage(self, rows: Sequence[Mapping[str, Any]]) -> str | None:
        """Write one chunk as the next staged Parquet file (§5.1 step 6); returns its key."""
        if not rows:
            return None
        table = self._table(rows)
        buffer = io.BytesIO()
        pq.write_table(table, buffer, compression=PARQUET_COMPRESSION)
        data = buffer.getvalue()
        key = staging_prefix(self.batch_id) + _part_name(len(self.staged))
        self.store.put(key, data)
        self.staged.append(key)
        self.rows += table.num_rows
        self.bytes += len(data)
        return key

    def publish(self) -> list[str]:
        """Move the staged files into the batch's final path (§5.1 step 7); returns their keys.

        Files of an earlier run of the same batch that this run did not write again (it had
        more chunks) are removed, so the final path holds exactly this run's files. Until the
        batch is marked COMMITTED in platform_meta, readers ignore the path: the manifest
        there, not the listing, is what a batch contains.
        """
        prefix = final_prefix(self.contract, self.ingested_at, self.batch_id)
        published = []
        for staged_key in self.staged:
            target = prefix + staged_key.rsplit("/", 1)[1]
            self.store.copy(staged_key, target)
            published.append(target)
        stale = [key for key in self.store.list(prefix) if key not in set(published)]
        if stale:
            self.store.delete(stale)
        leftovers = self.store.list(staging_prefix(self.batch_id))
        if leftovers:
            self.store.delete(leftovers)
        return published

    def _table(self, rows: Sequence[Mapping[str, Any]]) -> pa.Table:
        contract = self.contract
        source_columns = contract.bronze_columns
        data: dict[str, list[Any]] = {column.name: [] for column in source_columns}
        if contract.is_document:
            data[RAW_DOCUMENT_COLUMN] = []
        meta: dict[str, list[Any]] = {name: [] for name in BRONZE_METADATA_COLUMNS}
        for row in rows:
            for column in source_columns:
                data[column.name].append(_cell(column, row.get(column.name)))
            if contract.is_document:
                data[RAW_DOCUMENT_COLUMN].append(row[RAW_DOCUMENT_COLUMN])
            version = source_version(row[contract.watermark])
            meta["_record_id"].append(
                record_id(
                    contract.source_system, contract.source_entity, (row[key] for key in contract.primary_key), version
                )
            )
            meta["_source_system"].append(contract.source_system)
            meta["_source_entity"].append(contract.source_entity)
            meta["_batch_id"].append(self.batch_id)
            meta["_ingested_at"].append(self.ingested_at)
            meta["_source_version"].append(version)
            meta["_op"].append(BATCH_OP)
            meta["_contract_version"].append(contract.version)
        return pa.Table.from_pydict({**data, **meta}, schema=self.schema)


@dataclass
class FileBatchWriter:
    """Lands one delivered file in Bronze as a single Parquet object (§5.5 steps 4 and 7).

    Same staging-then-publish order as :class:`BatchWriter`. A file has no event time to
    version a row by, so ``_source_version`` is the ingestion time (microseconds, the same
    scale as a batch row's ``updated_at``): the later a file is ingested, the newer its rows
    are, and Silver's ``MERGE`` guard keeps the most recent version of a reference record.
    """

    store: ObjectStore
    contract: Contract
    batch_id: str
    ingested_at: datetime
    source_file: str
    checksum: str
    schema: pa.Schema = field(init=False)
    staged: list[str] = field(init=False, default_factory=list)
    rows: int = field(init=False, default=0)
    bytes: int = field(init=False, default=0)

    def __post_init__(self) -> None:
        if self.ingested_at.tzinfo is None:
            raise ValueError("ingested_at must be timezone-aware")
        self.schema = file_bronze_schema(self.contract)

    def reset_staging(self) -> None:
        leftovers = self.store.list(staging_prefix(self.batch_id))
        if leftovers:
            self.store.delete(leftovers)

    def stage(self, rows: Sequence[Mapping[str, Any]]) -> str | None:
        """Write the file's rows as one staged Parquet object; returns its key."""
        if not rows:
            return None
        table = self._table(rows)
        buffer = io.BytesIO()
        pq.write_table(table, buffer, compression=PARQUET_COMPRESSION)
        data = buffer.getvalue()
        key = staging_prefix(self.batch_id) + _part_name(0)
        self.store.put(key, data)
        self.staged.append(key)
        self.rows += table.num_rows
        self.bytes += len(data)
        return key

    def publish(self) -> list[str]:
        """Move the staged object to the file's final path and return its key."""
        prefix = final_prefix(self.contract, self.ingested_at, self.batch_id)
        published = []
        for staged_key in self.staged:
            target = prefix + staged_key.rsplit("/", 1)[1]
            self.store.copy(staged_key, target)
            published.append(target)
        if self.staged:
            self.store.delete(self.staged)
        return published

    def _table(self, rows: Sequence[Mapping[str, Any]]) -> pa.Table:
        contract = self.contract
        version = source_version(self.ingested_at)
        data: dict[str, list[Any]] = {column.name: [] for column in contract.columns}
        meta: dict[str, list[Any]] = {name: [] for name in BRONZE_METADATA_COLUMNS}
        for row in rows:
            for column in contract.columns:
                data[column.name].append(_cell(column, row.get(column.name)))
            meta["_record_id"].append(
                record_id(
                    contract.source_system, contract.source_entity, (row[key] for key in contract.primary_key), version
                )
            )
            meta["_source_system"].append(contract.source_system)
            meta["_source_entity"].append(contract.source_entity)
            meta["_batch_id"].append(self.batch_id)
            meta["_ingested_at"].append(self.ingested_at)
            meta["_source_version"].append(version)
            meta["_op"].append(BATCH_OP)
            meta["_contract_version"].append(contract.version)
        extra = {
            "_source_file": [self.source_file] * len(rows),
            "_file_checksum": [self.checksum] * len(rows),
        }
        assert tuple(extra) == FILE_METADATA_COLUMNS
        return pa.Table.from_pydict({**data, **meta, **extra}, schema=self.schema)
