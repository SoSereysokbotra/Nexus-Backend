"""Shared building blocks for CDC and outbox Structured Streaming jobs (spec §5.2, §6.2, §6.5).

Everything here operates on plain PySpark ``DataFrame``s and Spark SQL/Iceberg APIs so both
live Kafka streams and offline unit/replay tests share one code path:

* **Bronze append-only exactly-once**: every non-empty micro-batch is appended to its Iceberg
  Bronze CDC table with ``edl.stream-query``, ``edl.stream-id`` and ``edl.stream-epoch`` snapshot
  properties, and skipped when a snapshot for that ``(query, id, epoch)`` already exists. The id is
  the streaming query's own, kept in its checkpoint: a new checkpoint counts epochs from 0 again,
  and without the id its first epochs would look committed and their events would be skipped.
* **Dead-letter queue (DLQ)**: unparseable Kafka records go to ``s3a://bronze/_dlq/<name>/`` with
  their raw payload bytes and error reason so the stream never crashes on poison pills.
* **Structured metrics logging**: emits ``edl_stream_event_latency_seconds`` summary stats
  (min/p50/p95/max) and counts per micro-batch.
"""

from __future__ import annotations

import logging
import re
import sys
import time
from collections.abc import Callable, Sequence
from datetime import datetime
from typing import TYPE_CHECKING

from ingestion import logs
from ingestion.contracts import Contract
from ingestion.metadata.store import MetadataStore
from processing.common import paths, tables
from processing.common.dq import rules as dq_rules

if TYPE_CHECKING:  # path and SQL helpers run and are tested without pyspark installed
    from pyspark.sql import Column, DataFrame, SparkSession

log = logging.getLogger("processing.streaming")

SNAPSHOT_QUERY_PROP = "edl.stream-query"
SNAPSHOT_ID_PROP = "edl.stream-id"
SNAPSHOT_EPOCH_PROP = "edl.stream-epoch"
NO_STREAM_ID = "adhoc"  # a batch handed to process_batch outside a streaming query (tests, replays)
VALID_TABLE = re.compile(r"^[a-zA-Z_][a-zA-Z0-9_]*(\.[a-zA-Z_][a-zA-Z0-9_]*){1,2}$")


def configure_logging() -> None:
    """One JSON line per event on stdout; without it Python drops everything below WARNING (§12.3)."""
    logs.configure(stream=sys.stdout)


def checkpoint_path(query_name: str) -> str:
    """``s3a://platform/checkpoints/<query_name>`` (§5.2, ADR-024)."""
    return paths.layer("BUCKET_PLATFORM", "checkpoints", query_name)


def dlq_path(dlq_name: str) -> str:
    """``s3a://bronze/_dlq/<dlq_name>`` (§5.2, §6.1)."""
    return paths.layer("BUCKET_BRONZE", "_dlq", dlq_name)


def _snapshots_table(table: str) -> str:
    """Iceberg's snapshots metadata table as Spark names it (``<table>.snapshots``)."""
    if not VALID_TABLE.match(table):
        raise ValueError(f"invalid Iceberg table identifier: {table!r}")
    return f"{table}.snapshots"


def stream_id(batch_df: DataFrame) -> str:
    """The running streaming query's id; it lives in the checkpoint and survives a restart."""
    query_id = batch_df.sparkSession.sparkContext.getLocalProperty("sql.streaming.queryId")
    if not query_id:
        raise RuntimeError("no streaming query id in the Spark context: not called from foreachBatch")
    return query_id


def is_json_object(text: Column) -> Column:
    """True when ``text`` parses as a JSON object, and never null.

    ``from_json`` cannot answer this: it turns malformed text into a struct of nulls, not a null.
    """
    from pyspark.sql import functions as F

    return F.coalesce(F.ltrim(text).startswith("{") & F.try_parse_json(text).isNotNull(), F.lit(False))


def parse_timestamp(text: Column) -> Column:
    """An ISO-8601 or epoch-microseconds timestamp; null, not an error, when it is neither.

    Spark 4 runs in ANSI mode, where a plain cast of a bad value fails the query: one poison
    message would stop the stream for good (it is read again after every restart).
    """
    from pyspark.sql import functions as F

    trimmed = F.trim(text)
    return F.when(trimmed.rlike(r"^-?\d{13,18}$"), F.timestamp_micros(trimmed.try_cast("bigint"))).otherwise(
        trimmed.try_cast("timestamp")
    )


def parse_date(text: Column) -> Column:
    """An ISO date or Debezium's days since 1970-01-01; null when it is neither."""
    from pyspark.sql import functions as F

    trimmed = F.trim(text)
    return F.when(
        trimmed.rlike(r"^-?\d{1,6}$"), F.date_add(F.lit("1970-01-01").cast("date"), trimmed.try_cast("int"))
    ).otherwise(trimmed.try_cast("date"))


def batch_id(query_name: str, stream: str, epoch_id: int | str) -> str:
    """``_batch_id`` and Silver run id of one micro-batch: ``<query>:<stream id>:<epoch>``."""
    return f"{query_name}:{stream[:8]}:{epoch_id}"


def epoch_committed(spark: SparkSession, table: str, query_name: str, stream: str, epoch_id: int | str) -> bool:
    """True when ``table`` already has a snapshot for ``(query_name, stream, epoch_id)`` (§5.2)."""
    from pyspark.sql import functions as F

    if not spark.catalog.tableExists(table):
        return False
    snaps = spark.sql(
        f"SELECT summary['{SNAPSHOT_QUERY_PROP}'] AS stream_query, summary['{SNAPSHOT_ID_PROP}'] AS stream_id, "
        f"summary['{SNAPSHOT_EPOCH_PROP}'] AS stream_epoch "
        f"FROM {_snapshots_table(table)}"
    )
    matched = snaps.filter(
        (F.col("stream_query") == F.lit(query_name))
        & (F.col("stream_id") == F.lit(stream))
        & (F.col("stream_epoch") == F.lit(str(epoch_id)))
    )
    return not matched.limit(1).isEmpty()


def ensure_bronze_cdc_table(
    spark: SparkSession,
    table: str,
    columns: Sequence[tuple[str, str]],
    *,
    location: str,
) -> None:
    """Creates an append-only Iceberg Bronze CDC table partitioned by ``days(_ingested_at)`` (§6.4)."""
    spark.sql(tables.create_columns_sql(table, columns, location=location, partition="days(_ingested_at)"))


def append_bronze_once(
    spark: SparkSession,
    df: DataFrame,
    *,
    table: str,
    location: str,
    columns: Sequence[tuple[str, str]],
    query_name: str,
    stream: str,
    epoch_id: int | str,
) -> bool:
    """Append ``df`` to ``table`` iff ``(query_name, stream, epoch_id)`` was not already committed.

    Returns ``True`` when a snapshot was appended and ``False`` when skipped (duplicate epoch or
    empty frame). Never updates or deletes existing rows (§6.2, ADR-003).
    """
    ensure_bronze_cdc_table(spark, table, columns, location=location)
    if epoch_committed(spark, table, query_name, stream, epoch_id):
        logs.event(log, "bronze_epoch_skipped", table=table, query=query_name, epoch=str(epoch_id))
        return False
    selected = df.select(*[name for name, _ in columns])
    if selected.isEmpty():
        return False
    (
        selected.writeTo(table)
        .option(f"snapshot-property.{SNAPSHOT_QUERY_PROP}", query_name)
        .option(f"snapshot-property.{SNAPSHOT_ID_PROP}", stream)
        .option(f"snapshot-property.{SNAPSHOT_EPOCH_PROP}", str(epoch_id))
        .append()
    )
    return True


def write_dlq(bad_df: DataFrame, *, dlq_name: str, stream: str, epoch_id: int | str) -> int:
    """Write unparseable Kafka records to ``s3a://bronze/_dlq/<dlq_name>/stream=<id>/epoch=<epoch_id>/``.

    Overwriting the per-epoch prefix keeps DLQ writes idempotent under micro-batch replays.
    """
    cached = bad_df.cache()
    try:
        count = cached.count()
        if count == 0:
            return 0
        target = f"{dlq_path(dlq_name)}/stream={stream}/epoch={epoch_id}"
        cached.write.mode("overwrite").parquet(target)
        return count
    finally:
        cached.unpersist()


def kafka_stream(
    spark: SparkSession,
    *,
    bootstrap_servers: str,
    topic: str,
    starting_offsets: str = "earliest",
    include_headers: bool = False,
    max_offsets_per_trigger: int | None = None,
) -> DataFrame:
    """Open a Kafka Structured Streaming source DataFrame.

    ``failOnDataLoss`` stays on: if the offsets after the checkpoint are gone from Kafka (retention,
    a recreated topic), the events are lost, and the stream must stop rather than skip them.
    """
    reader = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", topic)
        .option("startingOffsets", starting_offsets)
        .option("failOnDataLoss", "true")
    )
    if include_headers:
        reader = reader.option("includeHeaders", "true")
    if max_offsets_per_trigger is not None and max_offsets_per_trigger > 0:
        reader = reader.option("maxOffsetsPerTrigger", str(max_offsets_per_trigger))
    return reader.load()


def ensure_quarantine_table(spark: SparkSession, table: str, location: str) -> None:
    """Ensure ``silver.quarantine_<entity>`` exists with the standard schema (§8.4)."""
    from processing.silver.loader import QUARANTINE_COLUMNS

    spark.sql(tables.create_columns_sql(table, QUARANTINE_COLUMNS, location=location))


def load_quarantine(
    spark: SparkSession,
    rejected: DataFrame,
    *,
    contract: Contract,
    quarantine_table: str,
    quarantine_location: str,
) -> int:
    """Merge rejected record versions into ``silver.quarantine_<entity>``; return row count."""
    from pyspark.sql import functions as F

    from processing.common.dq import engine

    cached = rejected.cache()
    try:
        count = cached.count()
        if count == 0:
            return 0
        ensure_quarantine_table(spark, quarantine_table, quarantine_location)
        source_columns = list(contract.column_names)
        # Materialize the rejected rows: a temp view whose plan still references a catalog table
        # cannot be planned as the source of a MERGE in Spark 4 (the rejected plan derives from
        # the Silver table read that drops duplicates). A local checkpoint keeps the data on the
        # executors and cuts that lineage; a failed micro-batch is replayed from the checkpoint.
        source = (
            cached.select(
                F.col("_record_id"),
                F.col("_batch_id"),
                F.col("_source_system"),
                F.col("_source_entity"),
                F.to_json(F.struct(*[F.col(name) for name in source_columns])).alias("record"),
                F.col(engine.FAILED).alias("failed_rules"),
                F.col(engine.REASONS).alias("failure_reasons"),
                F.current_timestamp().alias("quarantined_at"),
                F.lit("OPEN").alias("resolution_status"),
            )
            .dropDuplicates(["_record_id"])
            .localCheckpoint(eager=True)
        )
        try:
            source.createOrReplaceTempView("stream_quarantine_source")
            spark.sql(tables.quarantine_sql(quarantine_table, "stream_quarantine_source"))
            return count
        finally:
            source.unpersist(blocking=False)
    finally:
        cached.unpersist()


def record_stream_dq(
    metadata_factory: Callable[[], MetadataStore] | None,
    *,
    contract: Contract,
    run_id: str,
    counts: list[tuple[str, int, int]],
    rules: Sequence[dq_rules.Rule],
    rows_upserted: int,
    rows_quarantined: int,
    rows_dropped: int = 0,
) -> dict[str, int]:
    """Persist rule counts and a COMMITTED ``silver_runs`` row so Gold DQ gates work (§8.5, §8.6)."""
    failed_by_rule = {rule_id: failed for rule_id, _, failed in counts}
    if metadata_factory is None:
        return failed_by_rule
    descriptions = {rule.id: rule.description for rule in rules}
    severity = {rule.id: rule.severity for rule in rules}
    try:
        with metadata_factory() as metadata:
            metadata.start_silver(run_id, contract.name)
            for rule_id, passed, failed in counts:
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
            metadata.commit_silver(
                run_id,
                contract.name,
                batch_ids=[],
                rows_upserted=rows_upserted,
                rows_quarantined=rows_quarantined,
                rows_dropped=rows_dropped,
            )
    except Exception as exc:  # noqa: BLE001 - streaming must not stall if optional metadata logging errs
        log.warning("stream DQ metadata persistence failed for %s: %s", run_id, exc)
    return failed_by_rule


def collect_dq_counts(
    checked: DataFrame, rules: Sequence[dq_rules.Rule], spark: SparkSession
) -> list[tuple[str, int, int]]:
    """Evaluate row-level, unique, and reference rules on a micro-batch frame."""
    from processing.common.dq import engine

    counts = engine.rule_counts(checked, rules)
    total = engine.total_rows(checked)
    for rule_id, failed in engine.unique_counts(checked, rules):
        counts.append((rule_id, total - failed, failed))
    for rule_id, failed in engine.reference_counts(checked, rules, spark):
        counts.append((rule_id, total - failed, failed))
    return counts


def latency_summary(df: DataFrame, *, event_epoch_seconds: Column, until: Column | None = None) -> dict:
    """``edl_stream_event_latency_seconds`` min/p50/p95/max in seconds (§12.1).

    It runs from the source's own timestamp to ``until``: ``_ingested_at`` by default, which is
    when the micro-batch started; a caller passes the commit time to measure until the event was
    readable in Silver.
    """
    from pyspark.sql import functions as F

    end = F.col("_ingested_at").cast("double") if until is None else until
    valid = df.filter(event_epoch_seconds.isNotNull())
    if valid.isEmpty():
        return {}
    lat = valid.select(F.greatest(F.lit(0.0), end - event_epoch_seconds.cast("double")).alias("latency_s"))
    row = lat.agg(
        F.count("*").alias("n"),
        F.min("latency_s").alias("min_s"),
        F.percentile_approx("latency_s", [0.5, 0.95]).alias("pcts"),
        F.max("latency_s").alias("max_s"),
        F.sum("latency_s").alias("sum_s"),
    ).first()
    if row is None or row["n"] == 0:
        return {}
    pcts = row["pcts"] or [None, None]
    return {
        "events": int(row["n"]),
        "sum_s": round(float(row["sum_s"]), 3),
        "min_s": round(float(row["min_s"]), 3),
        "p50_s": round(float(pcts[0]), 3) if pcts[0] is not None else None,
        "p95_s": round(float(pcts[1]), 3) if pcts[1] is not None else None,
        "max_s": round(float(row["max_s"]), 3),
    }


def log_batch_event(stream_name: str, epoch_id: int | str, metrics: dict) -> None:
    """Emit one structured JSON metric line per processed micro-batch (§12.3)."""
    logs.event(log, "stream_micro_batch", stream=stream_name, epoch=str(epoch_id), **metrics)


def publish_batch_metrics(
    stream_name: str,
    *,
    latency: dict | None,
    entity: str,
    counts: list[tuple[str, int, int]],
    quarantine_open: int,
    rules: Sequence[dq_rules.Rule],
) -> None:
    """Best-effort Pushgateway metrics for one processed micro-batch (spec §12.1)."""
    from ingestion import metrics

    if latency:
        metrics.record_stream_latency(stream_name, latency)
    metrics.record_dq(
        entity=entity,
        counts=counts,
        quarantine_open=quarantine_open,
        severities={rule.id: rule.severity for rule in rules},
    )


def add_progress_listener(spark: SparkSession, stream_name: str) -> None:
    """Push stream lag and progress timestamp from Spark's Kafka source progress (§12.1).

    Spark 4.1 reports ``maxOffsetsBehindLatest`` (and avg/min) for the Kafka source in
    StreamingQueryProgress, so no second Kafka offset query is needed. Listener callbacks run
    on the driver; a push failure is ignored by :mod:`ingestion.metrics`.
    """
    from pyspark.sql.streaming.listener import StreamingQueryListener

    from ingestion import metrics

    class ProgressListener(StreamingQueryListener):
        def onQueryStarted(self, event: object) -> None:
            pass

        def onQueryProgress(self, event: object) -> None:
            progress = getattr(event, "progress", None)
            if progress is None:
                return
            raw_ts = progress["timestamp"]
            try:
                progress_ts = datetime.fromisoformat(str(raw_ts).replace("Z", "+00:00")).timestamp()
            except ValueError:
                progress_ts = time.time()
            lag_events: int | None = None
            for source in progress["sources"]:
                values = source.get("metrics", {})
                raw_lag = values.get("maxOffsetsBehindLatest")
                if raw_lag is not None:
                    try:
                        lag_events = int(float(raw_lag))
                    except (TypeError, ValueError):
                        lag_events = None
            batch_ms = progress["batchDuration"]
            duration_s = round(float(batch_ms) / 1000.0, 3) if batch_ms is not None else None
            metrics.record_stream_progress(
                stream_name, progress_ts=progress_ts, lag_events=lag_events, duration_s=duration_s
            )

        def onQueryIdle(self, event: object) -> None:
            # Spark 3.5+ reports an idle query here, not in onQueryProgress: still alive.
            raw_ts = getattr(event, "timestamp", None)
            try:
                idle_ts = datetime.fromisoformat(str(raw_ts).replace("Z", "+00:00")).timestamp()
            except ValueError:
                idle_ts = time.time()
            metrics.record_stream_idle(stream_name, idle_ts=idle_ts)

        def onQueryTerminated(self, event: object) -> None:
            pass

    spark.streams.addListener(ProgressListener())
