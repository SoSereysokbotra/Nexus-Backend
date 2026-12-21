"""Bronze -> Silver for one entity (spec §7.1, §7.2, §8).

The steps, in order:

1. **Which batches?** The ones `platform_meta` says are COMMITTED and that no earlier run
   recorded as loaded (or all of them with ``--full``, §7.3).
2. **Read Bronze** through the batch manifest, never by listing a folder (§5.1).
3. **Deduplicate** on the primary key, keeping each record's highest `_source_version`
   (§5.3, §7.1).
4. **Standardize** to the contract's shape (§7.1).
5. **Check** with the entity's rules; the `error` failures are separated out (§8).
6. **Load** the valid rows with a MERGE guarded by `_source_version`, add the rejected
   versions to `silver.quarantine_<entity>` (§7.1, §8.4), and write the child tables the
   entity derives (§7.2, `silver.claim_status_events`).
7. **Record** the rule counts in `platform_meta.dq_results` and the run in `silver_runs`
   (§8.6).

Nothing is written to Silver until step 6, and the Silver table gets one Iceberg commit (the
quarantine table its own), so a reader never sees half a load. The rule counts of step 7 are
computed before step 6: a rule that cannot run (a missing reference table) fails the run
before anything is written.

A derived column (a claim's ``closed_at``) is produced by the standardizer like any other
column, so it is checked and loaded the same way (§7.1).
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from ingestion import contracts, logs, metrics
from ingestion.contracts import Contract
from ingestion.metadata.store import BatchRun, MetadataStore
from processing.common import paths, tables
from processing.common.dq import engine
from processing.common.dq import rules as dq_rules
from processing.common.dq.engine import ERROR_OK, FAILED, REASONS
from processing.silver.specs import DerivedTable, EntitySpec

log = logging.getLogger("processing.silver")

QUARANTINE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("_record_id", "string"),
    ("_batch_id", "string"),
    ("_source_system", "string"),
    ("_source_entity", "string"),
    ("record", "string"),
    ("failed_rules", "array<string>"),
    ("failure_reasons", "array<string>"),
    ("quarantined_at", "timestamp"),
    ("resolution_status", "string"),
)


@dataclass
class Summary:
    entity: str
    status: str  # COMMITTED, SKIPPED or FAILED
    run_id: str | None = None
    batches: int = 0
    rows_read: int = 0
    rows_dropped: int = 0
    rows_loaded: int = 0
    rows_quarantined: int = 0
    error_rate: float = 0.0
    failed_by_rule: dict[str, int] = field(default_factory=dict)
    error: str | None = None

    def json(self) -> str:
        return json.dumps(asdict(self), separators=(",", ":"), default=str)


def run_id_for(entity: str, batches: list[BatchRun], attempted_at: datetime) -> str:
    """One id per attempt, so a re-run or a ``--full`` rebuild keeps the earlier run's record."""
    first = batches[0].batch_id if batches else "-"
    last = batches[-1].batch_id if batches else "-"
    stamp = attempted_at.isoformat(timespec="microseconds")
    return hashlib.sha256(f"{entity}|{first}|{last}|{stamp}".encode()).hexdigest()[:16]


def bronze_uris(batches: list[BatchRun]) -> list[str]:
    """The batches' Parquet files as ``s3a://`` URIs; ``batch_runs.files`` holds bucket keys."""
    return [paths.layer("BUCKET_BRONZE", key) for batch in batches for key in (batch.files or [])]


def build(
    spec: EntitySpec,
    *,
    spark: SparkSession,
    metadata: MetadataStore,
    full: bool = False,
    pipeline_run_id: str | None = None,
) -> Summary:
    """Loads one Silver table; returns what happened (see the module docstring)."""
    began = time.monotonic()
    contract = contracts.load(spec.contract)
    system, entity = contract.source_system, contract.source_entity
    summary = Summary(spec.entity, "SKIPPED")
    pipeline = metrics.pipeline_name("silver", spec.entity)

    batches = metadata.committed_batches(system, entity) if full else metadata.pending_batches(system, entity)
    files = bronze_uris(batches)
    rules = dq_rules.for_entity(spec.entity)
    if not files:
        _refresh_orphans(spark, spec, contract, rules)
        metrics.record_pipeline(pipeline, round(time.monotonic() - began, 3), stage="silver")
        with logs.bind(pipeline=pipeline, entity=spec.entity, pipeline_run_id=pipeline_run_id):
            logs.event(log, "silver_run", **asdict(summary), batch_ids=[])
        return summary

    run_id = run_id_for(contract.name, batches, datetime.now(UTC))
    summary.run_id, summary.batches = run_id, len(batches)
    batch_ids = [batch.batch_id for batch in batches]
    metadata.start_silver(run_id, contract.name, full_rebuild=full)
    with logs.bind(pipeline=pipeline, entity=spec.entity, run_id=run_id, pipeline_run_id=pipeline_run_id):
        try:
            raw = spark.read.parquet(*files)
            summary.rows_read = raw.count()

            bronze = prepare(spec, raw)
            checked = engine.with_checks(bronze, rules).cache()
            loaded = checked.count()
            summary.rows_dropped = max(0, summary.rows_read - loaded)

            valid = engine.with_orphan_flag(checked.filter(F.col(ERROR_OK)), rules, spark)
            rejected = checked.filter(~F.col(ERROR_OK))
            summary.rows_loaded = valid.count()
            summary.rows_quarantined = rejected.count()
            summary.error_rate = round(engine.rejection_rate(summary.rows_quarantined, loaded), 6)
            counts = _dq_counts(checked, rules, spark)

            _ensure_table(spark, spec, contract)
            columns = tables.table_columns(contract, spec.extra_columns)
            valid.select(*columns).createOrReplaceTempView("silver_source")
            spark.sql(
                tables.merge_sql(
                    spec.table, "silver_source", key=contract.primary_key, columns=columns, allow_same_version=full
                )
            )

            for derived in spec.derived:
                _load_derived(spark, derived, valid, allow_same_version=full)

            if summary.rows_loaded:
                _resolve_quarantined(spark, spec, contract, valid)
            if summary.rows_quarantined:
                _load_quarantine(spark, spec, contract, rejected)
            _refresh_orphans(spark, spec, contract, rules)

            summary.failed_by_rule = _record_dq(metadata, contract, run_id, counts, rules)
            metadata.commit_silver(
                run_id,
                contract.name,
                batch_ids=batch_ids,
                rows_upserted=summary.rows_loaded,
                rows_quarantined=summary.rows_quarantined,
                rows_dropped=summary.rows_dropped,
            )
            summary.status = "COMMITTED"
            metrics.record_dq(
                entity=spec.entity,
                counts=counts,
                quarantine_open=engine.quarantine_open_count(spark, spec.quarantine_table),
                severities={rule.id: rule.severity for rule in rules},
            )
            metrics.record_pipeline(pipeline, round(time.monotonic() - began, 3), stage="silver")
            logs.event(log, "silver_run", **asdict(summary), batch_ids=batch_ids)
            return summary
        except BaseException as err:
            metadata.fail_silver(run_id, f"{type(err).__name__}: {err}")
            summary.status, summary.error = "FAILED", f"{type(err).__name__}: {err}"
            logs.event(log, "silver_run", **asdict(summary), batch_ids=batch_ids, log_level=logging.ERROR)
            raise
        finally:
            if "checked" in locals():
                checked.unpersist()


def prepare(spec: EntitySpec, raw: DataFrame) -> DataFrame:
    """Steps 3 and 4 for one entity: deduplicate on the key, standardize, add §7.1 columns.

    It takes a frame, not files, so a test can feed the same rows in another physical order
    and get the same result (§10.1, §18 M2: the shuffle-input test).
    """
    contract = contracts.load(spec.contract)
    return (
        raw.transform(_deduplicate(contract)).transform(spec.standardize).transform(_add_silver_columns(contract, spec))
    )


def _deduplicate(contract: Contract):
    def transform(df: DataFrame) -> DataFrame:
        return tables.latest_versions(df, contract.primary_key)

    return transform


def _add_silver_columns(contract: Contract, spec: EntitySpec):
    """The five §7.1 columns, next to the lineage columns quarantine needs."""
    updated = F.col(contract.watermark) if contract.watermarked else F.col("_ingested_at")
    deleted = F.col(spec.deleted_at).isNotNull() if spec.deleted_at else F.lit(False)

    def transform(df: DataFrame) -> DataFrame:
        return (
            df.withColumn("_source_version", F.col("_source_version").cast("bigint"))
            .withColumn("_first_seen_at", F.col("_ingested_at"))
            .withColumn("_last_updated_at", updated)
            .withColumn("_last_batch_id", F.col("_batch_id"))
            .withColumn("_is_deleted", deleted)
        )

    return transform


def _load_derived(
    spark: SparkSession, derived: DerivedTable, valid: DataFrame, *, allow_same_version: bool = False
) -> None:
    """Writes a child table from the same valid rows, with the same guarded MERGE (§7.1)."""
    spark.sql(tables.create_columns_sql(derived.table, derived.columns, location=derived.location))
    columns = [name for name, _ in derived.columns]
    derived.standardize(valid).select(*columns).createOrReplaceTempView("derived_source")
    spark.sql(
        tables.merge_sql(
            derived.table,
            "derived_source",
            key=derived.key,
            columns=columns,
            allow_same_version=allow_same_version,
        )
    )


def _load_quarantine(spark: SparkSession, spec: EntitySpec, contract: Contract, rejected: DataFrame) -> None:
    """Writes the rejected record versions to `silver.quarantine_<entity>` (§8.4)."""
    fields = [f"  {name:<18} {kind}" for name, kind in QUARANTINE_COLUMNS]
    spark.sql(
        f"CREATE TABLE IF NOT EXISTS {spec.quarantine_table} (\n"
        + ",\n".join(fields)
        + "\n)\nUSING iceberg"
        + f"\nLOCATION '{spec.quarantine_location}'"
        + "\nTBLPROPERTIES ('format-version' = '2')"
    )
    source_columns = list(contract.column_names)
    if contract.is_document:
        # The flattened columns are what DQ judged; the document is what the source sent (§8.4).
        source_columns.append(contracts.RAW_DOCUMENT_COLUMN)
    (
        rejected.select(
            F.col("_record_id"),
            F.col("_batch_id"),
            F.col("_source_system"),
            F.col("_source_entity"),
            F.to_json(F.struct(*[F.col(name) for name in source_columns])).alias("record"),
            F.col(FAILED).alias("failed_rules"),
            F.col(REASONS).alias("failure_reasons"),
            F.current_timestamp().alias("quarantined_at"),
            F.lit("OPEN").alias("resolution_status"),
        )
        .dropDuplicates(["_record_id"])
        .createOrReplaceTempView("quarantine_source")
    )
    spark.sql(tables.quarantine_sql(spec.quarantine_table, "quarantine_source"))


def _ensure_table(spark: SparkSession, spec: EntitySpec, contract: Contract) -> None:
    """Creates the Silver table if missing and appends any newly added extra columns."""
    spark.sql(
        tables.create_table_sql(
            spec.table,
            contract,
            location=spec.location,
            partition=spec.partition,
            extra_columns=spec.extra_columns,
        )
    )
    existing = {field.name for field in spark.table(spec.table).schema}
    missing = [(name, kind) for name, kind in spec.extra_columns if name not in existing]
    if missing:
        cols = ", ".join(f"{name} {kind}" for name, kind in missing)
        spark.sql(f"ALTER TABLE {spec.table} ADD COLUMNS ({cols})")


def _resolve_quarantined(spark: SparkSession, spec: EntitySpec, contract: Contract, valid: DataFrame) -> None:
    """Marks OPEN quarantine rows FIXED_AT_SOURCE when a valid version enters Silver (§8.4)."""
    if not spark.catalog.tableExists(spec.quarantine_table):
        return
    open_rows = (
        spark.table(spec.quarantine_table).filter(F.col("resolution_status") == "OPEN").select("_record_id", "record")
    )
    if open_rows.isEmpty():
        return
    key_cols = list(contract.primary_key)
    for col in key_cols:
        open_rows = open_rows.withColumn(f"__q_{col}", F.get_json_object(F.col("record"), f"$.{col}"))
    valid_keys = valid.select(
        *[F.col(col).cast("string").alias(f"__v_{col}") for col in key_cols],
        F.col("_record_id").alias("__valid_record_id"),
    ).dropDuplicates([f"__v_{col}" for col in key_cols])
    join_cond = [open_rows[f"__q_{col}"] == valid_keys[f"__v_{col}"] for col in key_cols]
    resolved_ids = (
        open_rows.join(F.broadcast(valid_keys), join_cond, "inner")
        .filter(F.col("_record_id") != F.col("__valid_record_id"))
        .select("_record_id")
        .distinct()
    )
    rows = resolved_ids.collect()
    if not rows:
        return
    spark.createDataFrame(rows, schema=resolved_ids.schema).createOrReplaceTempView("resolved_quarantine_ids")
    spark.sql(
        f"MERGE INTO {spec.quarantine_table} t\n"
        f"USING resolved_quarantine_ids s\n"
        f"ON t._record_id = s._record_id\n"
        f"WHEN MATCHED THEN UPDATE SET resolution_status = 'FIXED_AT_SOURCE'"
    )


def _refresh_orphans(spark: SparkSession, spec: EntitySpec, contract: Contract, rules: list[dq_rules.Rule]) -> None:
    """Re-checks flagged ``_dq_orphan`` rows in Silver and clears any whose parent arrived (§8.3)."""
    ref_rules = [rule for rule in rules if rule.check == "exists_in"]
    if not ref_rules or not spark.catalog.tableExists(spec.table):
        return
    if not all(spark.catalog.tableExists(rule.table) for rule in ref_rules):
        return
    flagged = spark.table(spec.table).filter(F.col(engine.ORPHAN_COL).isNull() | F.col(engine.ORPHAN_COL))
    if flagged.isEmpty():
        return
    prior_col = "__prior_orphan"
    rechecked = engine.with_orphan_flag(flagged.withColumnRenamed(engine.ORPHAN_COL, prior_col), rules, spark)
    changed = (
        rechecked.filter(F.col(prior_col).isNull() | (F.col(prior_col) != F.col(engine.ORPHAN_COL)))
        .select(*contract.primary_key, engine.ORPHAN_COL)
        .dropDuplicates(list(contract.primary_key))
    )
    rows = changed.collect()
    if not rows:
        return
    spark.createDataFrame(rows, schema=changed.schema).createOrReplaceTempView("resolved_orphans")
    on = " AND ".join(f"t.{col} = s.{col}" for col in contract.primary_key)
    spark.sql(
        f"MERGE INTO {spec.table} t\n"
        f"USING resolved_orphans s\n"
        f"ON {on}\n"
        f"WHEN MATCHED THEN UPDATE SET {engine.ORPHAN_COL} = s.{engine.ORPHAN_COL}"
    )


def _dq_counts(checked: DataFrame, rules: list[dq_rules.Rule], spark: SparkSession) -> list[tuple[str, int, int]]:
    """(rule id, passed, failed) for every rule: the row-level ones, then the counted ones."""
    counts = engine.rule_counts(checked, rules)
    total = engine.total_rows(checked)
    for rule_id, failed in engine.unique_counts(checked, rules):
        counts.append((rule_id, total - failed, failed))
    for rule_id, failed in engine.reference_counts(checked, rules, spark):
        counts.append((rule_id, total - failed, failed))
    return counts


def _record_dq(
    metadata: MetadataStore,
    contract: Contract,
    run_id: str,
    counts: list[tuple[str, int, int]],
    rules: list[dq_rules.Rule],
) -> dict[str, int]:
    """Writes one dq_results row per rule (§8.6) and returns the failed counts per rule."""
    descriptions = {rule.id: rule.description for rule in rules}
    severity = {rule.id: rule.severity for rule in rules}
    failed_by_rule: dict[str, int] = {}
    for rule_id, passed, failed in counts:
        failed_by_rule[rule_id] = failed
        metadata.record_dq(
            run_id=run_id,
            source_system=contract.source_system,
            source_entity=contract.source_entity,
            rule_id=rule_id,
            severity=severity.get(rule_id, "warn"),
            passed=passed,
            failed=failed,
            details={"description": descriptions.get(rule_id, "")},
        )
    return failed_by_rule
