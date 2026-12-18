"""Runs the DQ rules against a DataFrame (spec §8.1, §8.4, §8.5).

Two outputs per row: whether it may enter Silver, and why not. A record that fails any
`error` rule goes to `silver.quarantine_<entity>` with every failed rule and a readable
reason; a `warn` failure is counted and the record goes through (§8.1).

Row-level rules become columns, so the whole check is one pass over the data:

    with_checks(df) -> df with __dq_error_ok, __dq_failed (array), __dq_reasons (array)

`unique` and `exists_in` judge a value against other rows or a reference table, so they are
counted separately (:func:`unique_counts`, :func:`reference_counts`) and reported. They never
quarantine a record: a duplicate email or an unknown country code is data the platform keeps
and reports (§8.2 CUS-004, CUS-005 are warnings).
"""

from __future__ import annotations

from collections.abc import Sequence

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F

from processing.common.dq.rules import Rule

ERROR_OK = "__dq_error_ok"
FAILED = "__dq_failed"
REASONS = "__dq_reasons"

# Checks the engine evaluates per row; the others are counts (rules.is_row_level says the same).
ROW_CHECKS = ("not_null", "regex", "expr")


def with_checks(df: DataFrame, rules: Sequence[Rule]) -> DataFrame:
    """Adds the three check columns to ``df``; ``df`` must already be standardized."""
    checks = [(rule, expression(df, rule)) for rule in rules if rule.check in ROW_CHECKS]
    if not checks:
        return (
            df.withColumn(ERROR_OK, F.lit(True))
            .withColumn(FAILED, F.array().cast("array<string>"))
            .withColumn(REASONS, F.array().cast("array<string>"))
        )

    error_ok = F.lit(True)
    for rule, ok in checks:
        if rule.is_error:
            error_ok = error_ok & ok
    failed = F.filter(
        F.array(*[F.when(~ok, F.lit(rule.id)) for rule, ok in checks]).cast("array<string>"),
        lambda value: value.isNotNull(),
    )
    reasons = F.filter(
        F.array(*[F.when(~ok, F.lit(f"{rule.id}: {rule.description}")) for rule, ok in checks]).cast("array<string>"),
        lambda value: value.isNotNull(),
    )
    return df.withColumn(ERROR_OK, error_ok).withColumn(FAILED, failed).withColumn(REASONS, reasons)


def expression(df: DataFrame, rule: Rule) -> Column:
    """The expression that is true when a row passes ``rule`` (row-level checks only)."""
    if rule.check == "not_null":
        condition = F.lit(True)
        for name in rule.columns:
            condition = condition & F.col(name).isNotNull()
        return condition
    if rule.check == "regex":
        condition = F.lit(True)
        for name in rule.columns:
            matched = F.coalesce(F.col(name).rlike(rule.pattern), F.lit(False))
            ok = (F.col(name).isNull() | matched) if rule.allow_null else matched
            condition = condition & ok
        return condition
    if rule.check == "expr":
        return F.coalesce(F.expr(f"({rule.expression})"), F.lit(False))
    raise ValueError(f"rule {rule.id}: check {rule.check!r} is not evaluated per row")


def rule_counts(df: DataFrame, rules: Sequence[Rule]) -> list[tuple[str, int, int]]:
    """(rule id, passed, failed) for every row-level rule, in rule order (§8.6)."""
    checks = [rule for rule in rules if rule.check in ROW_CHECKS]
    if not checks:
        return []
    aggregates = []
    for rule in checks:
        failed = F.array_contains(F.col(FAILED), rule.id)
        aggregates.append(F.sum(F.when(failed, 0).otherwise(1)).alias(f"passed_{rule.id}"))
        aggregates.append(F.sum(F.when(failed, 1).otherwise(0)).alias(f"failed_{rule.id}"))
    (row,) = df.agg(*aggregates).collect()
    # sum() over an empty frame is null; a batch with no rows passed and failed nothing.
    return [(rule.id, int(row[f"passed_{rule.id}"] or 0), int(row[f"failed_{rule.id}"] or 0)) for rule in checks]


def unique_counts(df: DataFrame, rules: Sequence[Rule]) -> list[tuple[str, int]]:
    """(rule id, rows sharing their key with another row) for every `unique` rule.

    Only rows inside the rule's ``where`` count, and a null key is no value, so it is never a
    duplicate of another null.
    """
    results: list[tuple[str, int]] = []
    for rule in rules:
        if rule.check != "unique":
            continue
        scope = (df.filter(F.expr(rule.where)) if rule.where else df).dropna(subset=list(rule.columns))
        duplicate_rows = scope.groupBy(*rule.columns).count().filter(F.col("count") > 1)
        (row,) = duplicate_rows.agg(F.coalesce(F.sum("count"), F.lit(0)).alias("rows")).collect()
        results.append((rule.id, int(row["rows"])))
    return results


def reference_counts(df: DataFrame, rules: Sequence[Rule], spark) -> list[tuple[str, int]]:
    """(rule id, rows whose value is missing from the reference table) for every `exists_in` rule."""
    results: list[tuple[str, int]] = []
    for rule in rules:
        if rule.check != "exists_in":
            continue
        if spark is None:
            raise ValueError(f"rule {rule.id}: exists_in needs a SparkSession to read {rule.table}")
        if not spark.catalog.tableExists(rule.table):
            raise ValueError(f"rule {rule.id}: reference table {rule.table} does not exist yet; build it first")
        reference = spark.read.format("iceberg").load(rule.table).select(F.col(rule.key).alias("__key"))
        missing = (df.filter(F.expr(rule.where)) if rule.where else df).dropna(subset=list(rule.columns))
        for name in rule.columns:
            missing = missing.join(F.broadcast(reference), F.col(name) == F.col("__key"), "left_anti")
        results.append((rule.id, missing.count()))
    return results


ORPHAN_COL = "_dq_orphan"


def with_orphan_flag(df: DataFrame, rules: Sequence[Rule], spark) -> DataFrame:
    """Adds ``_dq_orphan`` (true when any ``exists_in`` reference is missing, §8.3)."""
    ref_rules = [rule for rule in rules if rule.check == "exists_in"]
    if not ref_rules:
        return df
    out = df.withColumn(ORPHAN_COL, F.lit(False))
    for idx, rule in enumerate(ref_rules):
        scope = F.expr(rule.where) if rule.where else F.lit(True)
        if spark is None or not spark.catalog.tableExists(rule.table):
            for name in rule.columns:
                out = out.withColumn(ORPHAN_COL, F.col(ORPHAN_COL) | (scope & F.col(name).isNotNull()))
            continue
        reference = spark.read.format("iceberg").load(rule.table).select(F.col(rule.key)).distinct()
        for col_idx, name in enumerate(rule.columns):
            alias = f"__ref_key_{idx}_{col_idx}"
            ref_col = reference.select(F.col(rule.key).alias(alias))
            out = (
                out.join(F.broadcast(ref_col), F.col(name) == F.col(alias), "left")
                .withColumn(ORPHAN_COL, F.col(ORPHAN_COL) | (scope & F.col(name).isNotNull() & F.col(alias).isNull()))
                .drop(alias)
            )
    return out


def total_rows(df: DataFrame) -> int:
    return df.count()


def rejection_rate(rejected: int, total: int) -> float:
    """Share of rows rejected by an `error` rule; a run over this share is alarming (§8.5)."""
    return 0.0 if total == 0 else rejected / total


def quarantine_open_count(spark, table: str) -> int:
    """Number of OPEN rows in a quarantine table; 0 when the table does not exist yet (§12.1)."""
    if not spark.catalog.tableExists(table):
        return 0
    return int(spark.table(table).filter(F.col("resolution_status") == F.lit("OPEN")).count())
