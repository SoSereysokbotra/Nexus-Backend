"""Source schema drift: a table source's live columns against its contract (spec §11, M6 F8).

The extractor runs :func:`compare` before it reads a batch from a PostgreSQL source:

- **added** (the source has a column the contract does not map): the batch goes on; the column
  is not landed until the contract maps it. Alert: info.
- **compatible** (a type change that keeps every value, e.g. ``integer`` to ``bigint``, or a
  decimal with another precision but the same scale): the batch goes on; the contract needs a
  bump. A value that no longer fits the contract type still fails the Bronze write safely.
  Alert: warning.
- **removed**: a required column (non-nullable, primary key or watermark) stops the batch; an
  optional one is landed as NULL and the batch goes on. Alert: critical.
- **changed** (any other type change, e.g. ``timestamptz`` to ``text``): the batch stops.
  Alert: critical.

A stopped batch is FAILED before anything is written, so Bronze never holds rows that do not
match the ``_contract_version`` they carry, and the watermark does not move: after the contract
is updated, the next run reads the same window again. Document sources (claims) are not
checked here; their drift lands in ``_raw_document``.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass

from ingestion.contracts import Contract

# information_schema.columns.data_type values each contract type accepts as unchanged.
PG_TYPES: dict[str, frozenset[str]] = {
    "bigint": frozenset({"bigint"}),
    "integer": frozenset({"integer"}),
    "string": frozenset({"character varying", "character", "text"}),
    "boolean": frozenset({"boolean"}),
    "decimal": frozenset({"numeric"}),
    "date": frozenset({"date"}),
    "timestamp": frozenset({"timestamp with time zone"}),
    "json": frozenset({"json", "jsonb"}),
}
# Integer types whose values always fit, or fail safely, in the contract type's Arrow column.
COMPATIBLE_INTEGERS = frozenset({"smallint", "integer", "bigint"})
KINDS = ("added", "compatible", "removed", "changed")


class SchemaDriftError(RuntimeError):
    """The source no longer matches its contract in a way that would corrupt Bronze."""


@dataclass(frozen=True)
class SourceColumn:
    name: str
    data_type: str
    nullable: bool = True
    precision: int | None = None
    scale: int | None = None


@dataclass(frozen=True)
class Change:
    column: str
    kind: str  # one of KINDS
    detail: str
    breaking: bool


@dataclass(frozen=True)
class Report:
    contract: str
    changes: tuple[Change, ...]

    @property
    def breaking(self) -> tuple[Change, ...]:
        return tuple(change for change in self.changes if change.breaking)

    @property
    def null_columns(self) -> frozenset[str]:
        """Optional contract columns the source dropped: landed as NULL."""
        return frozenset(c.column for c in self.changes if c.kind == "removed" and not c.breaking)

    def counts(self) -> dict[str, int]:
        return {kind: sum(1 for change in self.changes if change.kind == kind) for kind in KINDS}

    def summary(self) -> str:
        if not self.changes:
            return f"{self.contract}: the source matches the contract"
        parts = [f"{c.column} {c.kind} ({c.detail}){' BREAKING' if c.breaking else ''}" for c in self.changes]
        return f"{self.contract}: schema drift: " + "; ".join(parts)


def _type_text(column: SourceColumn) -> str:
    if column.data_type == "numeric" and column.precision is not None:
        return f"numeric({column.precision},{column.scale})"
    return column.data_type


def compare(contract: Contract, actual: Sequence[SourceColumn]) -> Report:
    """Classify every difference between the contract's columns and the source's columns."""
    if contract.is_document or contract.is_file:
        raise ValueError(f"{contract.name}: drift is checked for table sources only")
    source = {column.name: column for column in actual}
    required = set(contract.primary_key) | {contract.watermark}
    changes: list[Change] = []
    for column in contract.columns:
        live = source.get(column.name)
        if live is None:
            is_required = not column.nullable or column.name in required
            reason = "required by the contract" if is_required else "optional: landed as NULL"
            changes.append(Change(column.name, "removed", reason, breaking=is_required))
            continue
        expected = PG_TYPES[column.type]
        if live.data_type in expected:
            if column.type == "decimal" and (live.precision, live.scale) != (column.precision, column.scale):
                detail = f"numeric({column.precision},{column.scale}) -> {_type_text(live)}"
                if live.scale == column.scale:
                    changes.append(Change(column.name, "compatible", detail, breaking=False))
                else:
                    changes.append(Change(column.name, "changed", detail + ": the scale changed", breaking=True))
            continue
        detail = f"{column.type} -> {_type_text(live)}"
        if column.type in ("integer", "bigint") and live.data_type in COMPATIBLE_INTEGERS:
            changes.append(Change(column.name, "compatible", detail, breaking=False))
        else:
            changes.append(Change(column.name, "changed", detail, breaking=True))
    mapped = set(contract.column_names)
    for name in sorted(source.keys() - mapped):
        changes.append(Change(name, "added", f"{_type_text(source[name])}, not in the contract", breaking=False))
    return Report(contract.name, tuple(changes))
