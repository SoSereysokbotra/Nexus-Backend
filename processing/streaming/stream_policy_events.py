"""Structured Streaming job for policy outbox events: Kafka -> bronze.policy_events + silver.policy_events (spec §5.2).

Run as a long-lived streaming service under the ``spark_streaming`` storage identity (§6.1):

    docker compose --profile streaming-jobs up -d stream-policy-events

Or in one-shot catch-up mode (``--once``):

    SPARK_STORAGE_ROLE=STREAMING docker compose --profile spark,catalog,lake,streaming run --rm spark \
        /opt/edl/processing/streaming/stream_policy_events.py --once
"""

from __future__ import annotations

import argparse
import os
import sys
import time
from collections.abc import Callable

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from ingestion import contracts, logs, metrics
from ingestion.contracts import Contract
from ingestion.metadata.store import MetadataStore
from processing.common import paths, tables
from processing.common.dq import engine
from processing.common.dq import rules as dq_rules
from processing.streaming import common

QUERY_NAME = "stream_policy_events"
DEFAULT_TOPIC = "nexus.policy.events"
BRONZE_TABLE = "lake.bronze.policy_events"
SILVER_TABLE = "lake.silver.policy_events"
QUARANTINE_TABLE = "lake.silver.quarantine_policy_events"
DLQ_NAME = "policy_events"

BRONZE_COLUMNS: tuple[tuple[str, str], ...] = (
    ("_record_id", "string"),
    ("_source_system", "string"),
    ("_source_entity", "string"),
    ("_batch_id", "string"),
    ("_ingested_at", "timestamp"),
    ("_source_version", "string"),
    ("_op", "string"),
    ("_contract_version", "int"),
    ("event_id", "string"),
    ("aggregate_id", "string"),
    ("event_type", "string"),
    ("event_version", "int"),
    ("occurred_at", "timestamp"),
    ("payload", "string"),
    ("_kafka_topic", "string"),
    ("_kafka_partition", "int"),
    ("_kafka_offset", "bigint"),
    ("_kafka_timestamp", "timestamp"),
)

# Strings first so malformed v1 fields fail EVT-002 (quarantine) rather than corrupting JSON parsing (DLQ).
V1_PAYLOAD_SCHEMA = """
struct<
  policyId: string,
  customerId: string,
  policyNumber: string,
  policyType: string,
  premiumAmount: string,
  billingFrequency: string,
  startDate: string,
  endDate: string,
  oldStatus: string,
  newStatus: string,
  effectiveDate: string
>
"""


def _header(name: str) -> Column:
    """Extract a named Kafka record header decoded as UTF-8, unquoting JSON strings if needed."""
    matched = F.filter(F.col("headers"), lambda h: h["key"] == F.lit(name))
    raw = F.when(F.size(matched) > 0, matched.getItem(0)["value"].cast("string"))
    return F.trim(F.regexp_replace(raw, r'^"|"$', ""))


def _unquote(col: Column) -> Column:
    return F.trim(F.regexp_replace(col, r'^"|"$', ""))


def parse_events(raw_df: DataFrame, *, batch_id: str, contract: Contract) -> tuple[DataFrame, DataFrame]:
    """Split raw Kafka records into valid Bronze outbox events and unparseable DLQ records."""
    raw_value = F.col("value").cast("string")
    unwrapped = F.coalesce(F.get_json_object(raw_value, "$.payload"), raw_value)
    parsed_json = F.from_json(unwrapped, V1_PAYLOAD_SCHEMA)

    has_headers = "headers" in raw_df.columns
    event_id = _header("event_id") if has_headers else F.lit(None).cast("string")
    event_type = _header("event_type") if has_headers else F.lit(None).cast("string")
    raw_version = _header("event_version") if has_headers else F.lit(None).cast("string")
    raw_occurred = _header("occurred_at") if has_headers else F.lit(None).cast("string")

    # try_cast: a plain cast of a bad value fails the whole query in ANSI mode.
    event_version = raw_version.try_cast("int")
    occurred_at = common.parse_timestamp(raw_occurred)
    aggregate_id = F.coalesce(_unquote(F.col("key").cast("string")), parsed_json["policyId"])

    valid_json = common.is_json_object(unwrapped)
    valid_headers = (
        event_id.isNotNull()
        & (event_id != "")
        & event_type.isNotNull()
        & (event_type != "")
        & event_version.isNotNull()
        & occurred_at.isNotNull()
    )
    error_reason = (
        F.when(F.col("value").isNull(), F.lit("null_kafka_value"))
        .when(~valid_json, F.lit("invalid_json_payload"))
        .when(event_id.isNull() | (event_id == ""), F.lit("missing_header_event_id"))
        .when(event_type.isNull() | (event_type == ""), F.lit("missing_header_event_type"))
        .when(event_version.isNull(), F.lit("invalid_header_event_version"))
        .when(occurred_at.isNull(), F.lit("invalid_header_occurred_at"))
    )

    staged = (
        raw_df.withColumn("_raw_payload", raw_value)
        .withColumn("_error_reason", error_reason)
        .withColumn("_valid", valid_json & valid_headers)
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
                F.coalesce(aggregate_id, F.lit("")),
                event_id,
            ),
            256,
        ).alias("_record_id"),
        F.lit(contract.source_system).alias("_source_system"),
        F.lit(contract.source_entity).alias("_source_entity"),
        F.lit(batch_id).alias("_batch_id"),
        ingested_at.alias("_ingested_at"),
        event_id.alias("_source_version"),
        F.lit("event").alias("_op"),
        F.lit(contract.version).cast("int").alias("_contract_version"),
        event_id.alias("event_id"),
        aggregate_id.alias("aggregate_id"),
        event_type.alias("event_type"),
        event_version.alias("event_version"),
        occurred_at.alias("occurred_at"),
        unwrapped.alias("payload"),
        F.col("topic").alias("_kafka_topic"),
        F.col("partition").alias("_kafka_partition"),
        F.col("offset").alias("_kafka_offset"),
        F.col("timestamp").alias("_kafka_timestamp"),
    )
    return good, bad


def standardize_events(df: DataFrame) -> DataFrame:
    """Flatten the outbox event JSON payload into ``policy.policy_events`` columns."""
    p = F.from_json(F.col("payload"), V1_PAYLOAD_SCHEMA)
    return df.select(
        F.trim("event_id").alias("event_id"),
        F.trim("aggregate_id").alias("aggregate_id"),
        F.trim("event_type").alias("event_type"),
        F.col("event_version").cast("int").alias("event_version"),
        p["policyId"].try_cast("bigint").alias("policy_id"),
        p["customerId"].try_cast("bigint").alias("customer_id"),
        F.trim(p["policyNumber"]).alias("policy_number"),
        F.upper(F.trim(p["policyType"])).alias("policy_type"),
        p["premiumAmount"].try_cast("decimal(12,2)").alias("premium_amount"),
        F.upper(F.trim(p["billingFrequency"])).alias("billing_frequency"),
        p["startDate"].try_cast("date").alias("start_date"),
        p["endDate"].try_cast("date").alias("end_date"),
        F.upper(F.trim(p["oldStatus"])).alias("old_status"),
        F.upper(F.trim(p["newStatus"])).alias("new_status"),
        p["effectiveDate"].try_cast("date").alias("effective_date"),
        F.col("occurred_at").cast("timestamp").alias("occurred_at"),
        F.col("payload").alias("payload"),
        F.lit(1).cast("bigint").alias("_source_version"),
        F.col("_ingested_at").alias("_first_seen_at"),
        F.col("occurred_at").alias("_last_updated_at"),
        F.col("_batch_id").alias("_last_batch_id"),
        F.lit(False).alias("_is_deleted"),
        F.col("_record_id"),
        F.col("_batch_id"),
        F.col("_source_system"),
        F.col("_source_entity"),
    )


def silver_columns(contract: Contract) -> tuple[tuple[str, str], ...]:
    return tables.silver_columns(contract)


def process_batch(
    raw_df: DataFrame,
    epoch_id: int | str,
    *,
    stream: str,
    query_name: str = QUERY_NAME,
    bronze_table: str = BRONZE_TABLE,
    silver_table: str = SILVER_TABLE,
    quarantine_table: str = QUARANTINE_TABLE,
    dlq_name: str = DLQ_NAME,
    metadata_factory: Callable[[], MetadataStore] | None = MetadataStore,
) -> dict:
    """Bind the batch context and process one micro-batch."""
    batch_id = common.batch_id(query_name, stream, epoch_id)
    with logs.bind(
        pipeline=metrics.pipeline_name("stream", query_name),
        batch_id=batch_id,
        entity=contracts.load("policy.policy_events").source_entity,
        run_id=batch_id,
    ):
        return _process_batch(
            raw_df,
            epoch_id,
            stream=stream,
            query_name=query_name,
            bronze_table=bronze_table,
            silver_table=silver_table,
            quarantine_table=quarantine_table,
            dlq_name=dlq_name,
            metadata_factory=metadata_factory,
        )


def _process_batch(
    raw_df: DataFrame,
    epoch_id: int | str,
    *,
    stream: str,
    query_name: str = QUERY_NAME,
    bronze_table: str = BRONZE_TABLE,
    silver_table: str = SILVER_TABLE,
    quarantine_table: str = QUARANTINE_TABLE,
    dlq_name: str = DLQ_NAME,
    metadata_factory: Callable[[], MetadataStore] | None = MetadataStore,
) -> dict:
    """Process one micro-batch: DLQ -> Bronze outbox append -> dedup & EVT checks -> Silver fact table.

    The session is the batch's own: a streaming query runs in a clone of the job's session, so a
    view made from the batch does not exist in the job's.
    """
    spark = raw_df.sparkSession
    batch_id = common.batch_id(query_name, stream, epoch_id)
    contract = contracts.load("policy.policy_events")
    rules = dq_rules.for_entity("policy_events")
    bronze_location = paths.table_location("bronze", contract.source_system, bronze_table.rsplit(".", 1)[-1])
    silver_location = paths.table_location("silver", silver_table.rsplit(".", 1)[-1])
    quarantine_location = paths.table_location("silver", quarantine_table.rsplit(".", 1)[-1])

    good_raw, bad_raw = parse_events(raw_df, batch_id=batch_id, contract=contract)
    good = good_raw.cache()
    try:
        dlq_count = common.write_dlq(bad_raw, dlq_name=dlq_name, stream=stream, epoch_id=epoch_id)
        good_count = good.count()
        if good_count == 0:
            summary = {"good": 0, "dlq": dlq_count, "bronze_appended": False, "silver_appended": 0, "quarantined": 0}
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

        # Deduplicate in-batch (keep earliest arrival) AND filter out event_ids already in Silver (EVT-001).
        win = Window.partitionBy("event_id").orderBy(
            F.col("_kafka_partition").asc(), F.col("_kafka_offset").asc(), F.col("_ingested_at").asc()
        )
        batch_unique = good.withColumn("__rank", F.row_number().over(win)).filter(F.col("__rank") == 1).drop("__rank")
        in_batch_dupes = good_count - batch_unique.count()

        spark.sql(
            tables.create_columns_sql(
                silver_table,
                silver_columns(contract),
                location=silver_location,
                partition="months(occurred_at)",
            )
        )
        # What this batch itself wrote before a crash is a replay, not a duplicate delivery.
        silver_rows = spark.table(silver_table)
        delivered_before = silver_rows.filter(F.col("_last_batch_id") != F.lit(batch_id)).select("event_id")
        already_loaded = batch_unique.join(delivered_before, "event_id", "left_semi").count()
        novel = batch_unique.join(delivered_before, "event_id", "left_anti")
        evt_001_dupes = in_batch_dupes + already_loaded

        checked = engine.with_checks(standardize_events(novel), rules).cache()
        try:
            valid = checked.filter(F.col(engine.ERROR_OK))
            rejected = checked.filter(~F.col(engine.ERROR_OK))
            valid_count = valid.count()
            quarantined_count = common.load_quarantine(
                spark,
                rejected,
                contract=contract,
                quarantine_table=quarantine_table,
                quarantine_location=quarantine_location,
            )

            columns = tables.table_columns(contract)
            if valid_count:
                valid.select(*columns).createOrReplaceTempView("stream_policy_events_source")
                inserts = ", ".join(columns)
                values = ", ".join(f"s.{c}" for c in columns)
                spark.sql(
                    f"MERGE INTO {silver_table} t USING stream_policy_events_source s "
                    f"ON t.event_id = s.event_id "
                    f"WHEN NOT MATCHED THEN INSERT ({inserts}) VALUES ({values})"
                )

            silver_committed_at = time.time()
            counts = engine.rule_counts(checked, rules)
            counts.insert(0, ("EVT-001", good_count - evt_001_dupes, evt_001_dupes))
            failed_by_rule = common.record_stream_dq(
                metadata_factory,
                contract=contract,
                run_id=batch_id,
                counts=counts,
                rules=rules,
                rows_upserted=valid_count,
                rows_quarantined=quarantined_count,
                rows_dropped=evt_001_dupes,
            )
        finally:
            checked.unpersist()

        source_time = F.col("occurred_at").cast("double")
        latency = common.latency_summary(good, event_epoch_seconds=source_time)
        metrics = {
            "good": good_count,
            "dlq": dlq_count,
            "duplicates_dropped": evt_001_dupes,
            "bronze_appended": bronze_appended,
            "silver_appended": valid_count,
            "quarantined": quarantined_count,
            "failed_by_rule": failed_by_rule,
            "latency": latency,
            "latency_to_silver": common.latency_summary(
                good, event_epoch_seconds=source_time, until=F.lit(silver_committed_at)
            ),
        }
        common.log_batch_event(query_name, epoch_id, metrics)
        common.publish_batch_metrics(
            query_name,
            latency=latency,
            entity=contract.source_entity,
            counts=counts,
            quarantine_open=engine.quarantine_open_count(spark, quarantine_table),
            rules=rules,
        )
        return metrics
    finally:
        good.unpersist()


def run_stream(
    *,
    bootstrap_servers: str,
    topic: str = DEFAULT_TOPIC,
    trigger_seconds: int = 15,
    starting_offsets: str = "earliest",
    once: bool = False,
) -> None:
    """Start the policy events Structured Streaming query until stopped or drained (``once=True``)."""
    spark = SparkSession.builder.appName("edl-stream-policy-events").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    stream_df = common.kafka_stream(
        spark,
        bootstrap_servers=bootstrap_servers,
        topic=topic,
        starting_offsets=starting_offsets,
        include_headers=True,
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
    parser = argparse.ArgumentParser(description="Stream policy outbox events from Kafka into Bronze and Silver.")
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
