"""Read, validate and apply the data contracts in ``contracts/`` (spec §4, §11).

Each source table and collection has a versioned YAML contract, ``contracts/<source>/<entity>.yaml``
(the same path scheme as the committed Claims API spec). The contract is what the platform
*expects* from a source; the extractors use it to project the columns they land in Bronze and
the checks in M2 use it as the input schema.

Shape (all keys required unless noted)::

    contract: crm.customers        # matches the path: crm/customers.yaml
    version: 1                     # the value written to Bronze's _contract_version
    source_system: crm             # _source_system
    source_entity: customers       # _source_entity
    kind: table                    # optional: table (default), document or file
    description: "..."             # optional
    primary_key: [customer_id]
    watermark: updated_at          # the column the incremental window filters on (§5.1)
    promoted: [_id, claim_id, updated_at]   # optional; document sources only, see below
    columns:
      - name: customer_id
        type: bigint               # one of COLUMN_TYPES
        nullable: false
        description: "..."         # optional
      - name: premium_amount
        type: decimal
        precision: 12              # decimal only, required: Parquet stores a fixed decimal type
        scale: 2

Table sources land every contract column in Bronze. A document source (MongoDB) sets
``promoted``: Bronze then holds only those keys as columns, plus the whole original document
as JSON in ``_raw_document`` (§5.1 "MongoDB specifics"); the other columns describe what
the document is expected to contain, for the drift checks and for Silver.

A file source (``kind: file``, §5.5) describes a CSV delivered to the landing zone. It has
no watermark — a file is complete when it arrives — and its ``primary_key`` is the logical
key of a row, which the file ingestion job checks for duplicates. Bronze adds
``_source_file`` and ``_file_checksum`` to each row of such a contract.

Nothing here talks to a database or to storage: this module is the single definition of what
a valid contract is, shared by the extractors and their tests.
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[1]
CONTRACTS_DIR = REPO_ROOT / "contracts"

# Logical types. They describe the value, not the storage engine, so a Postgres BIGINT, a
# Mongo int and a Parquet int64 all map to "bigint"; the extractor maps them to Arrow types.
COLUMN_TYPES = {
    "bigint",
    "integer",
    "string",
    "boolean",
    "decimal",
    "date",
    "timestamp",
    "json",
}

# The columns the extractor adds to every Bronze record (§6.3), plus the raw document of a
# document source (§5.1). Every name starting with "_" is kept for the platform; the one
# exception a contract may use is MongoDB's own primary key, ``_id``.
BRONZE_METADATA_COLUMNS = (
    "_record_id",
    "_source_system",
    "_source_entity",
    "_batch_id",
    "_ingested_at",
    "_source_version",
    "_op",
    "_contract_version",
)
RAW_DOCUMENT_COLUMN = "_raw_document"
SOURCE_KEYS_ALLOWED = ("_id",)
KEY_NAME = re.compile(r"^_?[a-z][a-z0-9_]*$")
MAX_DECIMAL_PRECISION = 38
CONTRACT_NAME = re.compile(r"^(?P<source>[a-z][a-z0-9_]*)\.(?P<entity>[a-z][a-z0-9_]*)$")
# How the source hands its data over: a table we query, a document collection, a file, or an outbox stream.
CONTRACT_KINDS = ("table", "document", "file", "outbox")


class ContractError(ValueError):
    """A contract file is missing or invalid; the message names the file and the problem."""


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    nullable: bool = True
    description: str | None = None
    precision: int | None = None  # decimal only
    scale: int | None = None  # decimal only


@dataclass(frozen=True)
class Contract:
    name: str  # crm.customers
    version: int
    source_system: str
    source_entity: str
    primary_key: tuple[str, ...]
    watermark: str
    columns: tuple[Column, ...]
    description: str | None = None
    path: Path | None = None
    promoted: tuple[str, ...] = ()  # set only for a document source
    kind: str = "table"
    batch_enabled: bool = True

    @property
    def is_document(self) -> bool:
        """A document source lands ``_raw_document`` plus the promoted keys (§5.1)."""
        return bool(self.promoted)

    @property
    def is_file(self) -> bool:
        """A file source arrives as whole files in the landing zone (§5.5)."""
        return self.kind == "file"

    @property
    def bronze_columns(self) -> tuple[Column, ...]:
        """The source columns that become Bronze columns, in contract order."""
        if not self.is_document:
            return self.columns
        return tuple(column for column in self.columns if column.name in self.promoted)

    def column(self, name: str) -> Column:
        for column in self.columns:
            if column.name == name:
                return column
        raise KeyError(f"{self.name} has no column {name!r}")

    @property
    def column_names(self) -> tuple[str, ...]:
        return tuple(column.name for column in self.columns)

    @property
    def watermarked(self) -> bool:
        """Whether the contract is incrementally extractable (it has a watermark column)."""
        return bool(self.watermark)


def load(name: str, *, directory: Path = CONTRACTS_DIR) -> Contract:
    """Load ``<directory>/<source>/<entity>.yaml``, or ``name`` as a path if it names a file."""
    path = Path(name)
    if path.suffix in (".yaml", ".yml"):
        if not path.is_absolute():
            path = (directory / path) if not path.exists() else path
    else:
        match = CONTRACT_NAME.match(name)
        if not match:
            raise ContractError(f"contract name must look like '<source>.<entity>', not {name!r}")
        path = directory / match["source"] / f"{match['entity']}.yaml"
    if not path.is_file():
        raise ContractError(f"no contract file at {path}")
    return parse(path)


def parse(path: Path) -> Contract:
    """Validate the contract at ``path`` and return it."""
    try:
        raw: Any = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as err:
        raise ContractError(f"{path}: not valid YAML: {err}") from err
    if not isinstance(raw, dict):
        raise ContractError(f"{path}: a contract must be a YAML mapping")

    def field(key: str, kind: type) -> Any:
        value = raw.get(key)
        # bool is an int in Python; a contract never means True where it asks for a number.
        if not isinstance(value, kind) or (kind is int and isinstance(value, bool)):
            name = {int: "an integer", str: "a string", list: "a list"}.get(kind, kind.__name__)
            raise ContractError(f"{path}: '{key}' must be {name}, got {value!r}")
        return value

    name = field("contract", str)
    match = CONTRACT_NAME.match(name)
    if not match:
        raise ContractError(f"{path}: 'contract' must look like '<source>.<entity>', not {name!r}")
    expected = f"{path.parent.name}/{path.stem}.yaml"
    if f"{match['source']}/{match['entity']}.yaml" != expected:
        raise ContractError(
            f"{path}: contract {name} does not match its path (expected {match['source']}/{match['entity']}.yaml)"
        )

    version = field("version", int)
    if version < 1:
        raise ContractError(f"{path}: 'version' must be >= 1")

    source_system = field("source_system", str)
    source_entity = field("source_entity", str)
    if (source_system, source_entity) != (match["source"], match["entity"]):
        raise ContractError(f"{path}: source_system/source_entity do not match contract {name}")

    raw_columns = raw.get("columns")
    if not isinstance(raw_columns, list) or not raw_columns:
        raise ContractError(f"{path}: 'columns' must be a non-empty list")
    columns: list[Column] = []
    for entry in raw_columns:
        if not isinstance(entry, dict):
            raise ContractError(f"{path}: every column must be a mapping, got {entry!r}")
        column_name = entry.get("name")
        if not isinstance(column_name, str) or not KEY_NAME.match(column_name):
            raise ContractError(f"{path}: invalid column name {column_name!r}")
        if column_name.startswith("_") and column_name not in SOURCE_KEYS_ALLOWED:
            raise ContractError(
                f"{path}: column name {column_name!r} is reserved: names starting with '_' "
                f"belong to the Bronze metadata (§6.3); only {SOURCE_KEYS_ALLOWED} may be used"
            )
        if column_name in {c.name for c in columns}:
            raise ContractError(f"{path}: duplicate column {column_name!r}")
        column_type = entry.get("type")
        if column_type not in COLUMN_TYPES:
            raise ContractError(
                f"{path}: {column_name} has unknown type {column_type!r} (one of {sorted(COLUMN_TYPES)})"
            )
        nullable = entry.get("nullable", True)
        if not isinstance(nullable, bool):
            raise ContractError(f"{path}: {column_name}.nullable must be true or false")
        precision, scale = entry.get("precision"), entry.get("scale")
        if column_type == "decimal":
            if not _is_int(precision) or not 1 <= precision <= MAX_DECIMAL_PRECISION:
                raise ContractError(
                    f"{path}: decimal {column_name} needs a precision between 1 and "
                    f"{MAX_DECIMAL_PRECISION}, got {precision!r}"
                )
            if not _is_int(scale) or not 0 <= scale <= precision:
                raise ContractError(
                    f"{path}: decimal {column_name} needs a scale between 0 and its precision, got {scale!r}"
                )
        elif precision is not None or scale is not None:
            raise ContractError(f"{path}: {column_name}: precision and scale apply to decimals only")
        unknown_keys = set(entry) - {"name", "type", "nullable", "description", "precision", "scale"}
        if unknown_keys:
            raise ContractError(f"{path}: {column_name} has unknown keys {sorted(unknown_keys)}")
        columns.append(Column(column_name, column_type, nullable, entry.get("description"), precision, scale))

    names = {column.name for column in columns}
    primary_key = raw.get("primary_key")
    if not isinstance(primary_key, list):
        raise ContractError(f"{path}: 'primary_key' must be a list")
    if not primary_key:
        raise ContractError(f"{path}: 'primary_key' must not be empty")
    unknown = [key for key in primary_key if key not in names]
    if unknown:
        raise ContractError(f"{path}: primary_key names unknown columns {unknown}")
    for key in primary_key:
        if next(c for c in columns if c.name == key).nullable:
            raise ContractError(f"{path}: primary key column {key!r} cannot be nullable")

    kind = raw.get("kind", "table")
    if kind not in CONTRACT_KINDS:
        raise ContractError(f"{path}: 'kind' must be one of {', '.join(CONTRACT_KINDS)}, got {kind!r}")

    watermark = raw.get("watermark")
    if kind == "file":
        # A file is complete when it arrives, so there is nothing to window on.
        if watermark is not None:
            raise ContractError(f"{path}: a file contract has no 'watermark'; remove it")
        watermark = ""
    elif not isinstance(watermark, str) or watermark not in names:
        raise ContractError(f"{path}: 'watermark' must name one of the columns, got {watermark!r}")
    elif next(c for c in columns if c.name == watermark).type != "timestamp":
        raise ContractError(f"{path}: watermark column {watermark!r} must be of type timestamp")

    promoted = raw.get("promoted", [])
    if not isinstance(promoted, list) or any(not isinstance(key, str) for key in promoted):
        raise ContractError(f"{path}: 'promoted' must be a list of column names")
    unknown = [key for key in promoted if key not in names]
    if unknown:
        raise ContractError(f"{path}: promoted names unknown columns {unknown}")
    if promoted and kind == "file":
        raise ContractError(f"{path}: a file contract has no 'promoted' columns")
    if promoted:
        # Bronze must still identify and window every record without parsing _raw_document.
        needed = [key for key in (*primary_key, watermark) if key not in promoted]
        if needed:
            raise ContractError(f"{path}: promoted must include the primary key and the watermark; missing {needed}")

    unknown_keys = set(raw) - {
        "contract",
        "version",
        "source_system",
        "source_entity",
        "description",
        "primary_key",
        "watermark",
        "promoted",
        "kind",
        "batch_enabled",
        "columns",
    }
    if unknown_keys:
        raise ContractError(f"{path}: unknown keys {sorted(unknown_keys)}")

    # A file lands in Bronze in batches (ingestion.external) and is built by build_silver;
    # only outbox contracts are stream-only unless they say otherwise.
    batch_enabled = raw.get("batch_enabled", kind != "outbox")
    if not isinstance(batch_enabled, bool):
        raise ContractError(f"{path}: 'batch_enabled' must be true or false, got {batch_enabled!r}")

    return Contract(
        name=name,
        version=version,
        source_system=source_system,
        source_entity=source_entity,
        primary_key=tuple(primary_key),
        watermark=watermark,
        columns=tuple(columns),
        description=raw.get("description"),
        path=path,
        promoted=tuple(promoted),
        kind=kind,
        batch_enabled=batch_enabled,
    )


def _is_int(value: Any) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def available(*, directory: Path = CONTRACTS_DIR) -> list[str]:
    """Names of the data contracts on disk (``crm.customers``, ...), sorted.

    The same folders hold the services' committed OpenAPI specs (``crm/customer-service-v1.yaml``,
    spec §4.7). A data contract is named after its entity, a lower-case identifier, so a
    hyphenated file name is an API spec and is not a data contract.
    """
    if not directory.is_dir():
        return []
    names = (f"{path.parent.name}.{path.stem}" for path in directory.glob("*/*.yaml"))
    return sorted(name for name in names if CONTRACT_NAME.match(name))


def load_all(*, directory: Path = CONTRACTS_DIR) -> dict[str, Contract]:
    return {name: load(name, directory=directory) for name in available(directory=directory)}
