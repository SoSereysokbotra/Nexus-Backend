"""Iceberg tables and the MERGE a Silver load uses (spec §6.2, §7.1, §7.4).

The DDL and the MERGE are built from the data contract, not written by hand, so a contract
change moves through Bronze and Silver together:

* every contract column keeps its logical type (§11.1);
* Silver adds the five columns of §7.1 to every table;
* the MERGE is guarded by ``_source_version``, which is what makes a load idempotent and safe
  in any order (§7.1): an older version of a record can never overwrite a newer one.

A Silver table has every contract column, not only the ones Bronze promotes: a document
source keeps its document in ``_raw_document`` and Silver is where it is flattened into the
contract's columns (§7.1). ``extra_columns`` are the derived columns a contract does not
have, such as a claim's ``closed_at``.

``_first_seen_at`` is set on insert only. A record that changes keeps the time it first
arrived, so "new customers this week" survives an update.
"""

from __future__ import annotations

from collections.abc import Sequence
from typing import TYPE_CHECKING

from ingestion.contracts import Column, Contract

if TYPE_CHECKING:  # the SQL builders run, and are tested, without pyspark installed
    from pyspark.sql import DataFrame

# The columns §7.1 adds to every Silver table.
SILVER_COLUMNS: tuple[tuple[str, str], ...] = (
    ("_source_version", "bigint"),
    ("_first_seen_at", "timestamp"),
    ("_last_updated_at", "timestamp"),
    ("_last_batch_id", "string"),
    ("_is_deleted", "boolean"),
)
# Set on insert, never on update: the first time the platform saw the record.
INSERT_ONLY_COLUMNS = ("_first_seen_at",)

SPARK_TYPES = {
    "bigint": "bigint",
    "integer": "int",
    "string": "string",
    "boolean": "boolean",
    "date": "date",
    "timestamp": "timestamp",
    "json": "string",
}


def spark_type(column: Column) -> str:
    if column.type == "decimal":
        return f"decimal({column.precision},{column.scale})"
    try:
        return SPARK_TYPES[column.type]
    except KeyError:
        raise ValueError(f"no Spark type for contract type {column.type!r}") from None


def create_table_sql(
    table: str,
    contract: Contract,
    *,
    location: str,
    partition: str | None = None,
    extra_columns: Sequence[tuple[str, str]] = (),
) -> str:
    """``CREATE TABLE IF NOT EXISTS`` for a Silver table (§6.4 partitioning, §7.1 columns)."""
    return create_columns_sql(table, silver_columns(contract, extra_columns), location=location, partition=partition)


def create_columns_sql(
    table: str, columns: Sequence[tuple[str, str]], *, location: str, partition: str | None = None
) -> str:
    """The same ``CREATE TABLE`` for a table whose columns are not a contract's (a derived one)."""
    fields = [f"  {name:<20} {kind}" for name, kind in columns]
    clause = ""
    if partition:
        clause = f"\nPARTITIONED BY ({partition})"
    return (
        f"CREATE TABLE IF NOT EXISTS {table} (\n"
        + ",\n".join(fields)
        + "\n)\nUSING iceberg"
        + clause
        + f"\nLOCATION '{location}'"
        + "\nTBLPROPERTIES ('format-version' = '2')"
    )


def add_columns_sql(table: str, columns: Sequence[tuple[str, str]], existing: Sequence[str]) -> str | None:
    """``ALTER TABLE ... ADD COLUMNS`` for the columns a table does not have yet, or None.

    An added column is the only change a published dataset may take in place (§7.4). It must be
    the last one: Iceberg appends it, and the writer matches the table's column order.
    """
    have = set(existing)
    missing = [(name, kind) for name, kind in columns if name not in have]
    if not missing:
        return None
    order = [name for name, _ in columns]
    if order[: len(order) - len(missing)] != [name for name in order if name in have]:
        raise ValueError(f"{table}: new columns {[n for n, _ in missing]} must come after the existing ones")
    fields = ", ".join(f"{name} {kind}" for name, kind in missing)
    return f"ALTER TABLE {table} ADD COLUMNS ({fields})"


def silver_columns(contract: Contract, extra_columns: Sequence[tuple[str, str]] = ()) -> tuple[tuple[str, str], ...]:
    """(name, Spark type) of a Silver table: contract columns, derived ones, then the §7.1 columns."""
    contract_columns = tuple((column.name, spark_type(column)) for column in contract.columns)
    return (*contract_columns, *extra_columns, *SILVER_COLUMNS)


def table_columns(contract: Contract, extra_columns: Sequence[tuple[str, str]] = ()) -> list[str]:
    """The exact column order of a Silver table: contract columns, derived ones, then §7.1."""
    return [name for name, _ in silver_columns(contract, extra_columns)]


def merge_sql(
    table: str, view: str, *, key: Sequence[str], columns: Sequence[str], allow_same_version: bool = False
) -> str:
    """The guarded MERGE of §7.1: only a newer source version replaces a row (or ``>=`` on full rebuild)."""
    on = " AND ".join(f"t.{name} = s.{name}" for name in key)
    updates = ", ".join(f"{name} = s.{name}" for name in columns if name not in key and name not in INSERT_ONLY_COLUMNS)
    inserts = ", ".join(columns)
    values = ", ".join(f"s.{name}" for name in columns)
    op = ">=" if allow_same_version else ">"
    return (
        f"MERGE INTO {table} t\n"
        f"USING {view} s\n"
        f"ON {on}\n"
        f"WHEN MATCHED AND s._source_version {op} t._source_version THEN UPDATE SET {updates}\n"
        f"WHEN NOT MATCHED THEN INSERT ({inserts}) VALUES ({values})"
    )


def quarantine_sql(table: str, view: str) -> str:
    """Adds a rejected record version once, and refreshes an open one on a re-run (§8.4)."""
    return (
        f"MERGE INTO {table} t\n"
        f"USING {view} s\n"
        f"ON t._record_id = s._record_id\n"
        f"WHEN MATCHED AND t.resolution_status = 'OPEN' THEN UPDATE SET\n"
        f"  failed_rules = s.failed_rules, failure_reasons = s.failure_reasons, quarantined_at = s.quarantined_at\n"
        f"WHEN NOT MATCHED THEN INSERT *"
    )


def latest_versions(df: DataFrame, key: Sequence[str], *, version_column: str = "_source_version") -> DataFrame:
    """One row per business key: its highest source version (the newest record version).

    Bronze keeps every version the source ever sent, including the overlap a window re-reads,
    so Silver deduplicates on the identity of §5.3 before it merges.

    A window that re-reads a record it already landed lands two identical copies of the same
    version that differ only in which batch delivered them. The tie-break is explicit (earliest
    ingestion, then batch id) so the copy that represents the record does not depend on the
    order the files happen to be read in (§10.1) — and it is the copy the platform saw first,
    which is what ``_first_seen_at`` means.
    """
    from pyspark.sql import Window
    from pyspark.sql import functions as F

    window = Window.partitionBy(*key).orderBy(
        F.col(version_column).desc(),
        F.col("_record_id").desc(),
        F.col("_ingested_at").asc(),
        F.col("_batch_id").asc(),
    )
    return df.withColumn("__rank", F.row_number().over(window)).filter(F.col("__rank") == 1).drop("__rank")
