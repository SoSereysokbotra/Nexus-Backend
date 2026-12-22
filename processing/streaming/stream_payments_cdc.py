"""Structured Streaming job for payment_db CDC: Kafka -> bronze.payments_cdc + silver.payments (spec §5.2).

Run as a long-lived streaming service under the ``spark_streaming`` storage identity (§6.1):

    docker compose --profile streaming-jobs up -d stream-payments-cdc

Or in one-shot catch-up mode (``--once``, processes all available offsets then exits):

    SPARK_STORAGE_ROLE=STREAMING docker compose --profile spark,catalog,lake,streaming run --rm spark \
        /opt/edl/processing/streaming/stream_payments_cdc.py --once
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from collections.abc import Callable

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from ingestion import contracts, logs, metrics
from ingestion.contracts import Contract
from ingestion.metadata.store import MetadataStore
from processing.common import paths, tables
from processing.common.dq import engine
from processing.common.dq import rules as dq_rules
from processing.silver import loader as silver_loader
from processing.silver import specs as silver_specs
from processing.silver.specs import EntitySpec
from processing.streaming import common

QUERY_NAME = "stream_payments_cdc"
DEFAULT_TOPIC = "nexus.payment_db.public.payments"
BRONZE_TABLE = "lake.bronze.payments_cdc"
DLQ_NAME = "payments_cdc"
# A batch row's version is updated_at in microseconds (about 1.7e15), a CDC row's is an LSN, which
# is a byte position in the WAL: 1e15 would be a petabyte of WAL.
BATCH_VERSION_FLOOR = 10**15
# Bounds a micro-batch, so catching up (the first snapshot, or a long stop) fits in memory.
MAX_OFFSETS_PER_TRIGGER = 50_000

BRONZE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("_record_id", "string"),
    ("_source_system", "string"),
    ("_source_entity", "string"),
    ("_batch_id", "string"),
    ("_ingested_at", "timestamp"),
    ("_source_version", "bigint"),
    ("_op", "string"),
    ("_contract_version", "int"),
    ("payment_id", "bigint"),
    ("policy_id", "bigint"),
    ("customer_id", "bigint"),
    ("amount", "decimal(12,2)"),
    ("currency", "string"),
    ("due_date", "date"),
    ("payment_date", "timestamp"),
    ("method", "string"),
    ("status", "string"),
    ("created_at", "timestamp"),
    ("updated_at", "timestamp"),
    ("_kafka_topic", "string"),
    ("_kafka_partition", "int"),
    ("_kafka_offset", "bigint"),
    ("_kafka_timestamp", "timestamp"),
    ("_source_ts_ms", "bigint"),
    ("_source_tx_id", "bigint"),
    ("_before_json", "string"),
    ("_after_json", "string"),
    ("_raw_payload", "string"),
)

_ROW_FIELDS = """
struct<
  payment_id: string,
  policy_id: string,
  customer_id: string,
  amount: string,
  currency: string,
  due_date: string,
  payment_date: string,
  method: string,
  status: string,
  created_at: string,
  updated_at: string
>
"""

ENVELOPE_SCHEMA = f"""
struct<
  before: {_ROW_FIELDS},
  after: {_ROW_FIELDS},
  op: string,
  ts_ms: bigint,
  source: struct<lsn: bigint, txId: bigint, ts_ms: bigint>
>
"""


def parse_events(raw_df: DataFrame, *, batch_id: str, contract: Contract) -> tuple[DataFrame, DataFrame]:
    """Split raw Kafka records into valid Bronze CDC rows and malformed DLQ rows."""
    raw_str = F.col("value").cast("string")
    unwrapped = F.coalesce(F.get_json_object(raw_str, "$.payload"), raw_str)
    parsed = F.from_json(unwrapped, ENVELOPE_SCHEMA)
    is_json = common.is_json_object(unwrapped)
    op = parsed["op"]
    row = F.when(op == F.lit("d"), parsed["before"]).otherwise(parsed["after"])

    # try_cast everywhere: a plain cast of a bad value fails the whole query in ANSI mode.
    payment_id = row["payment_id"].try_cast("bigint")
    policy_id = row["policy_id"].try_cast("bigint")
    customer_id = row["customer_id"].try_cast("bigint")
    amount = row["amount"].try_cast("decimal(12,2)")
    currency = F.trim(row["currency"])
    due_date = common.parse_date(row["due_date"])
    payment_date = common.parse_timestamp(row["payment_date"])
    method = F.trim(row["method"])
    status = F.trim(row["status"])
    created_at = common.parse_timestamp(row["created_at"])
    updated_at = common.parse_timestamp(row["updated_at"])

    lsn = parsed["source"]["lsn"]
    # Every condition is true or false, never null: a null would put a record in neither output.
    known_op = F.coalesce(op.isin("c", "u", "d", "r"), F.lit(False))
    valid_envelope = is_json & known_op & lsn.isNotNull() & payment_id.isNotNull()
    valid_types = F.coalesce(op == F.lit("d"), F.lit(False)) | (
        policy_id.isNotNull()
        & customer_id.isNotNull()
        & amount.isNotNull()
        & currency.isNotNull()
        & due_date.isNotNull()
        & created_at.isNotNull()
        & updated_at.isNotNull()
        & (row["payment_date"].isNull() | payment_date.isNotNull())
    )
    error_reason = (
        F.when(F.col("value").isNull(), F.lit("null_kafka_value"))
        .when(~is_json, F.lit("invalid_json_envelope"))
        .when(~known_op, F.lit("invalid_or_missing_op"))
        .when(lsn.isNull(), F.lit("missing_source_lsn"))
        .when(payment_id.isNull(), F.lit("missing_or_invalid_payment_id"))
        .when(~valid_types, F.lit("invalid_contract_column_type"))
    )

    staged = (
        raw_df.withColumn("_raw_payload", raw_str)
        .withColumn("_error_reason", error_reason)
        .withColumn("_valid", valid_envelope & valid_types)
    )

    bad = staged.filter(~F.col("_valid")).select(
        F.col("key").cast("string").alias("raw_key"),
        F.col("value").alias("raw_bytes"),
        F.col("_raw_payload").alias("raw_payload"),
        F.col("topic"),
        F.col("partition"),
        F.col("offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        F.col("_error_reason").alias("error_reason"),
        F.current_timestamp().alias("failed_at"),
        F.lit(batch_id).alias("_batch_id"),
    )

    ingested_at = F.current_timestamp()
    good = staged.filter(F.col("_valid")).select(
        F.sha2(
            F.concat_ws(
                "|",
                F.lit(contract.source_system),
                F.lit(contract.source_entity),
                payment_id.cast("string"),
                lsn.cast("string"),
            ),
            256,
        ).alias("_record_id"),
        F.lit(contract.source_system).alias("_source_system"),
        F.lit(contract.source_entity).alias("_source_entity"),
        F.lit(batch_id).alias("_batch_id"),
        ingested_at.alias("_ingested_at"),
        lsn.cast("bigint").alias("_source_version"),
        op.alias("_op"),
        F.lit(contract.version).cast("int").alias("_contract_version"),
        payment_id.alias("payment_id"),
        policy_id.alias("policy_id"),
        customer_id.alias("customer_id"),
        amount.alias("amount"),
        currency.alias("currency"),
        due_date.alias("due_date"),
        payment_date.alias("payment_date"),
        method.alias("method"),
        status.alias("status"),
        created_at.alias("created_at"),
        updated_at.alias("updated_at"),
        F.col("topic").alias("_kafka_topic"),
        F.col("partition").alias("_kafka_partition"),
        F.col("offset").alias("_kafka_offset"),
        F.col("timestamp").alias("_kafka_timestamp"),
        F.coalesce(parsed["source"]["ts_ms"], parsed["ts_ms"]).alias("_source_ts_ms"),
        parsed["source"]["txId"].alias("_source_tx_id"),
        F.to_json(parsed["before"]).alias("_before_json"),
        F.to_json(parsed["after"]).alias("_after_json"),
        F.col("_raw_payload").alias("_raw_payload"),
    )
    return good, bad


def _silver_merge_sql(table: str, view: str, columns: list[str]) -> str:
    """Guarded LSN-ordered Silver upsert supporting CDC hard deletes (§5.2).

    A delete of a payment Silver has not seen is inserted as a deleted row (a tombstone), not
    ignored: without it, an older insert that arrives later would bring the payment back.
    """
    updates = ", ".join(
        f"{name} = s.{name}" for name in columns if name != "payment_id" and name not in tables.INSERT_ONLY_COLUMNS
    )
    inserts = ", ".join(columns)
    values = ", ".join(f"s.{name}" for name in columns)
    return (
        f"MERGE INTO {table} t\n"
        f"USING {view} s\n"
        f"ON t.payment_id = s.payment_id\n"
        f"WHEN MATCHED AND s._source_version > t._source_version AND s._is_deleted THEN UPDATE SET\n"
        f"  _is_deleted = true,\n"
        f"  _source_version = s._source_version,\n"
        f"  _last_updated_at = s._last_updated_at,\n"
        f"  _last_batch_id = s._last_batch_id\n"
        f"WHEN MATCHED AND s._source_version > t._source_version AND NOT s._is_deleted THEN UPDATE SET {updates}\n"
        f"WHEN NOT MATCHED THEN INSERT ({inserts}) VALUES ({values})"
    )


def refuse_batch_versions(spark: SparkSession, spec: EntitySpec) -> None:
    """Stops the stream while the table holds rows the batch path wrote (§3.3).

    A batch version is far above any LSN, so the MERGE guard would drop every CDC change to those
    rows without a word. ``cutover_payments.py`` moves them over, once.
    """
    if not spark.catalog.tableExists(spec.table):
        return
    if not spark.table(spec.table).filter(F.col("_source_version") >= BATCH_VERSION_FLOOR).limit(1).isEmpty():
        raise SystemExit(
            f"error: {spec.table} still holds batch-versioned rows, which no CDC event can replace; "
            "run processing/streaming/cutover_payments.py first"
        )


def process_batch(
    raw_df: DataFrame,
    epoch_id: int | str,
    *,
    stream: str,
    query_name: str = QUERY_NAME,
    spec: EntitySpec = silver_specs.SPECS["payments"],
    bronze_table: str = BRONZE_TABLE,
    dlq_name: str = DLQ_NAME,
    metadata_factory: Callable[[], MetadataStore] | None = MetadataStore,
) -> dict:
    """Bind the batch context and process one micro-batch."""
    batch_id = common.batch_id(query_name, stream, epoch_id)
    with logs.bind(
        pipeline=metrics.pipeline_name("stream", query_name),
        batch_id=batch_id,
        entity=contracts.load(spec.contract).source_entity,
        run_id=batch_id,
    ):
        return _process_batch(
            raw_df,
            epoch_id,
            stream=stream,
            query_name=query_name,
            spec=spec,
            bronze_table=bronze_table,
            dlq_name=dlq_name,
            metadata_factory=metadata_factory,
        )


def _process_batch(
    raw_df: DataFrame,
    epoch_id: int | str,
    *,
    stream: str,
    query_name: str = QUERY_NAME,
    spec: EntitySpec = silver_specs.SPECS["payments"],
    bronze_table: str = BRONZE_TABLE,
    dlq_name: str = DLQ_NAME,
    metadata_factory: Callable[[], MetadataStore] | None = MetadataStore,
) -> dict:
    """Process one micro-batch: DLQ -> Bronze CDC append (idempotent) -> Silver payments MERGE.

    The session is the batch's own: a streaming query runs in a clone of the job's session, so a
    view made from the batch does not exist in the job's.
    """
    spark = raw_df.sparkSession
    batch_id = common.batch_id(query_name, stream, epoch_id)
    contract = contracts.load(spec.contract)
    rules = dq_rules.for_entity(spec.entity)
    bronze_location = paths.table_location("bronze", contract.source_system, bronze_table.rsplit(".", 1)[-1])

    good_raw, bad_raw = parse_events(raw_df, batch_id=batch_id, contract=contract)
    good = good_raw.cache()
    try:
        dlq_count = common.write_dlq(bad_raw, dlq_name=dlq_name, stream=stream, epoch_id=epoch_id)
        good_count = good.count()
        if good_count == 0:
            summary = {"good": 0, "dlq": dlq_count, "bronze_appended": False, "silver_upserted": 0, "quarantined": 0}
            common.log_batch_event(query_name, epoch_id, summary)
            return summary

        bronze_appended = common.append_bronze_once(
            spark,
            good,
            table=bronze_table,
            location=bronze_location,
            columns=BRONZE_COLUMNS,
            query_name=query_name,
            stream=stream,
            epoch_id=epoch_id,
        )

        dedup_window = Window.partitionBy("payment_id").orderBy(
            F.col("_source_version").desc(),
            F.col("_kafka_partition").desc(),
            F.col("_kafka_offset").desc(),
        )
        latest = (
            good.withColumn("__rank", F.row_number().over(dedup_window)).filter(F.col("__rank") == 1).drop("__rank")
        )
        # Split on the operation first: the standardizer keeps only the columns it knows.
        is_delete = F.col("_op") == F.lit("d")
        deletes = _to_silver(latest.filter(is_delete), spec, deleted=True).withColumn(engine.ORPHAN_COL, F.lit(False))
        upserts = _to_silver(latest.filter(~is_delete), spec, deleted=False)

        checked = engine.with_checks(upserts, rules).cache()
        try:
            rejected = checked.filter(~F.col(engine.ERROR_OK))
            valid_upserts = engine.with_orphan_flag(checked.filter(F.col(engine.ERROR_OK)), rules, spark)
            silver_loader._ensure_table(spark, spec, contract)
            columns = tables.table_columns(contract, spec.extra_columns)

            valid_count = valid_upserts.count()
            quarantined_count = common.load_quarantine(
                spark,
                rejected,
                contract=contract,
                quarantine_table=spec.quarantine_table,
                quarantine_location=spec.quarantine_location,
            )

            merged = deletes.select(*columns).unionByName(valid_upserts.select(*columns))
            if not merged.isEmpty():
                merged.createOrReplaceTempView("stream_payments_source")
                spark.sql(_silver_merge_sql(spec.table, "stream_payments_source", columns))

            if valid_count:
                silver_loader._resolve_quarantined(spark, spec, contract, valid_upserts)
            silver_loader._refresh_orphans(spark, spec, contract, rules)
            silver_committed_at = time.time()

            counts = common.collect_dq_counts(checked, rules, spark)
            failed_by_rule = common.record_stream_dq(
                metadata_factory,
                contract=contract,
                run_id=batch_id,
                counts=counts,
                rules=rules,
                rows_upserted=valid_count,
                rows_quarantined=quarantined_count,
                rows_dropped=max(0, good_count - latest.count()),
            )
        finally:
            checked.unpersist()

        # A snapshot read (op r) carries the time of the snapshot, not of a change.
        changes = good.filter(F.col("_op") != F.lit("r"))
        source_time = F.col("_source_ts_ms").cast("double") / F.lit(1000.0)
        latency = common.latency_summary(changes, event_epoch_seconds=source_time)
        metrics = {
            "good": good_count,
            "dlq": dlq_count,
            "bronze_appended": bronze_appended,
            "silver_upserted": valid_count,
            "quarantined": quarantined_count,
            "failed_by_rule": failed_by_rule,
            "latency": latency,
            "latency_to_silver": common.latency_summary(
                changes, event_epoch_seconds=source_time, until=F.lit(silver_committed_at)
            ),
        }
        common.log_batch_event(query_name, epoch_id, metrics)
        common.publish_batch_metrics(
            query_name,
            latency=latency,
            entity=contract.source_entity,
            counts=counts,
            quarantine_open=engine.quarantine_open_count(spark, spec.quarantine_table),
            rules=rules,
        )
        return metrics
    finally:
        good.unpersist()


def _to_silver(df: DataFrame, spec: EntitySpec, *, deleted: bool) -> DataFrame:
    return (
        df.transform(spec.standardize)
        .withColumn("_source_version", F.col("_source_version").cast("bigint"))
        .withColumn("_first_seen_at", F.col("_ingested_at"))
        .withColumn("_last_updated_at", F.coalesce(F.col("updated_at"), F.col("_ingested_at")))
        .withColumn("_last_batch_id", F.col("_batch_id"))
        .withColumn("_is_deleted", F.lit(deleted))
    )


def run_stream(
    *,
    bootstrap_servers: str,
    topic: str = DEFAULT_TOPIC,
    trigger_seconds: int = 15,
    starting_offsets: str = "earliest",
    once: bool = False,
    max_offsets_per_trigger: int = MAX_OFFSETS_PER_TRIGGER,
) -> None:
    """Start the Spark Structured Streaming query until stopped or (``once=True``) drained."""
    spark = SparkSession.builder.appName("edl-stream-payments-cdc").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    refuse_batch_versions(spark, silver_specs.SPECS["payments"])
    stream_df = common.kafka_stream(
        spark,
        bootstrap_servers=bootstrap_servers,
        topic=topic,
        starting_offsets=starting_offsets,
        max_offsets_per_trigger=max_offsets_per_trigger,
    )

    def run_batch(batch_df: DataFrame, epoch_id: int) -> None:
        # foreachBatch ignores a return value; the batch's metrics are logged inside.
        process_batch(batch_df, epoch_id, stream=common.stream_id(batch_df))

    writer = (
        stream_df.writeStream.queryName(QUERY_NAME)
        .option("checkpointLocation", common.checkpoint_path(QUERY_NAME))
        .foreachBatch(run_batch)
    )
    trigger = writer.trigger(availableNow=True) if once else writer.trigger(processingTime=f"{trigger_seconds} seconds")
    common.add_progress_listener(spark, QUERY_NAME)
    query = trigger.start()
    query.awaitTermination()


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Stream payment_db CDC from Kafka into Bronze and Silver.")
    parser.add_argument("--bootstrap-servers", default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"))
    parser.add_argument("--topic", default=DEFAULT_TOPIC)
    parser.add_argument("--trigger-seconds", type=int, default=int(os.environ.get("STREAMING_TRIGGER_SECONDS", "15")))
    parser.add_argument("--starting-offsets", default="earliest")
    parser.add_argument("--once", action="store_true", help="drain all currently available Kafka offsets and exit")
    args = parser.parse_args(argv)

    common.configure_logging()
    run_stream(
        bootstrap_servers=args.bootstrap_servers,
        topic=args.topic,
        trigger_seconds=args.trigger_seconds,
        starting_offsets=args.starting_offsets,
        once=args.once,
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
