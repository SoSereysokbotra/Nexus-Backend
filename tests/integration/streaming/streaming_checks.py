"""The M4 streaming checks that need Spark and the lake, but no live traffic (spec §5.2, §18 M4).

Runs inside the Spark container; ``test_streaming_checks.py`` next to it drives it from pytest.

    SPARK_STORAGE_ROLE=STREAMING docker compose --profile spark,catalog,lake run --rm spark \
        /opt/edl/tests/integration/streaming/streaming_checks.py

Every check feeds Kafka-shaped rows to the same ``process_batch`` the streams run, on scratch
tables (``_check_*``), so duplicates, reordering, replays and poison messages are exact and
repeatable. The last one compares the real ``silver.payments`` with what the M3 batch path makes
of the batch Bronze files. Prints one JSON line per check; exits non-zero if any failed.
"""

from __future__ import annotations

import dataclasses
import json
import sys
import traceback
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from typing import Any

from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql import functions as F

from ingestion import contracts
from ingestion.metadata.store import MetadataStore
from processing.common.dq import engine
from processing.common.dq import rules as dq_rules
from processing.silver import loader
from processing.silver.specs import SPECS
from processing.streaming import common, cutover_payments, maintenance
from processing.streaming import stream_payments_cdc as payments_job
from processing.streaming import stream_policy_events as events_job

SPEC = dataclasses.replace(SPECS["payments"], table_name="_check_payments")
BRONZE = "lake.bronze._check_payments_cdc"
DLQ = "_check_payments_cdc"
EVENTS_BRONZE = "lake.bronze._check_policy_events"
EVENTS_SILVER = "lake.silver._check_policy_events"
EVENTS_QUARANTINE = "lake.silver._check_quarantine_policy_events"
EVENTS_DLQ = "_check_policy_events"
SCRATCH = (
    SPEC.table,
    SPEC.quarantine_table,
    BRONZE,
    EVENTS_BRONZE,
    EVENTS_SILVER,
    EVENTS_QUARANTINE,
)
KAFKA_SCHEMA = (
    "key binary, value binary, topic string, partition int, offset bigint, timestamp timestamp, "
    "headers array<struct<key: string, value: binary>>"
)
BUSINESS = list(contracts.load(SPEC.contract).column_names)
NOW = datetime(2026, 12, 15, 10, 0, tzinfo=UTC)


class Checks:
    """Collects one result per check; a check that raises is a failure, not the end of the run."""

    def __init__(self) -> None:
        self.results: list[dict[str, Any]] = []

    def equal(self, name: str, actual: Any, expected: Any, **details: Any) -> None:
        ok = actual == expected
        self.results.append({"check": name, "status": "PASSED" if ok else "FAILED", **details})
        if not ok:
            self.results[-1].update(expected=expected, actual=actual)
        print(json.dumps(self.results[-1], default=str), flush=True)

    def run(self, check: Callable[[Checks, SparkSession], None], spark: SparkSession) -> None:
        drop_scratch(spark)
        try:
            check(self, spark)
        except Exception as err:  # noqa: BLE001
            self.results.append(
                {
                    "check": check.__name__,
                    "status": "FAILED",
                    "error": f"{type(err).__name__}: {err}",
                    "traceback": traceback.format_exc(),
                }
            )
            print(json.dumps(self.results[-1]), flush=True)


def drop_scratch(spark: SparkSession) -> None:
    for table in SCRATCH:
        spark.sql(f"DROP TABLE IF EXISTS {table} PURGE")


# ---------------------------------------------------------------- input builders


class Topic:
    """Numbers records as one Kafka partition would."""

    def __init__(self, spark: SparkSession) -> None:
        self.spark, self.offset = spark, 0

    def frame(self, records: list[tuple[str | None, str | None, dict[str, str]]]) -> DataFrame:
        rows = []
        for key, value, headers in records:
            rows.append(
                (
                    None if key is None else bytearray(key.encode()),
                    None if value is None else bytearray(value.encode()),
                    "check",
                    0,
                    self.offset,
                    NOW,
                    [(name, bytearray(text.encode())) for name, text in headers.items()],
                )
            )
            self.offset += 1
        return self.spark.createDataFrame(rows, KAFKA_SCHEMA)


def payment(payment_id: int, status: str = "PENDING", amount: str = "10.50", **changes: Any) -> dict[str, Any]:
    paid = "2026-12-02T09:00:00.123456Z" if status in ("COMPLETED", "REFUNDED") else None
    row = {
        "payment_id": payment_id,
        "policy_id": 1,
        "customer_id": 1,
        "amount": amount,
        "currency": "USD",
        "due_date": 20788,  # Debezium: days since 1970-01-01, 2026-12-01
        "payment_date": paid,
        "method": "CARD",
        "status": status,
        "created_at": "2026-12-01T00:00:00Z",
        "updated_at": "2026-12-02T09:00:00.123456Z",
    }
    return row | changes


def change(op: str, lsn: int, row: dict[str, Any]) -> tuple[str, str, dict[str, str]]:
    envelope = {
        "before": row if op in ("u", "d") else None,
        "after": None if op == "d" else row,
        "op": op,
        "ts_ms": 1797000000000,
        "source": {"lsn": lsn, "txId": lsn, "ts_ms": 1797000000000},
    }
    return str(row["payment_id"]), json.dumps(envelope), {}


def event(
    event_id: str, event_type: str, old: str | None, new: str, *, version: str = "1", **changes: Any
) -> tuple[str, str, dict[str, str]]:
    payload = {
        "policyId": 7,
        "customerId": 1,
        "policyNumber": "POL-7",
        "policyType": "AUTO",
        "premiumAmount": 120.50,
        "billingFrequency": "MONTHLY",
        "startDate": "2026-12-01",
        "endDate": "2027-11-30",
        "oldStatus": old,
        "newStatus": new,
        "effectiveDate": "2026-12-15",
    } | changes
    headers = {
        "event_id": event_id,
        "event_type": event_type,
        "event_version": version,
        "occurred_at": "2026-12-15T09:00:00.000001Z",
    }
    return "7", json.dumps(payload), headers


# ---------------------------------------------------------------- drivers and readers


def pay(frame: DataFrame, epoch: int, *, stream: str = "check-a") -> dict:
    return payments_job.process_batch(
        frame, epoch, stream=stream, spec=SPEC, bronze_table=BRONZE, dlq_name=DLQ, metadata_factory=None
    )


def emit(frame: DataFrame, epoch: int, *, stream: str = "check-e") -> dict:
    return events_job.process_batch(
        frame,
        epoch,
        stream=stream,
        bronze_table=EVENTS_BRONZE,
        silver_table=EVENTS_SILVER,
        quarantine_table=EVENTS_QUARANTINE,
        dlq_name=EVENTS_DLQ,
        metadata_factory=None,
    )


def state(spark: SparkSession, table: str = SPEC.table) -> dict[int, list]:
    """payment_id -> [status, amount, version, deleted]."""
    rows = spark.table(table).select("payment_id", "status", "amount", "_source_version", "_is_deleted").collect()
    return {r["payment_id"]: [r["status"], str(r["amount"]), r["_source_version"], r["_is_deleted"]] for r in rows}


def business_rows(spark: SparkSession, table: str = SPEC.table) -> list[Row]:
    columns = [*BUSINESS, "_source_version", "_is_deleted"]
    return sorted(spark.table(table).select(*columns).collect(), key=lambda r: r["payment_id"])


def operations(spark: SparkSession, table: str) -> list[str]:
    return [
        r["operation"] for r in spark.sql(f"SELECT operation FROM {table}.snapshots ORDER BY committed_at").collect()
    ]


def data_files(spark: SparkSession, table: str) -> int:
    return spark.sql(f"SELECT count(*) AS n FROM {table}.files").first()["n"]


# ---------------------------------------------------------------- checks


def check_changes_and_replay(checks: Checks, spark: SparkSession) -> None:
    topic = Topic(spark)
    first = [change("r", 100, payment(1)), change("c", 101, payment(2)), change("c", 102, payment(3))]
    second = [
        change("u", 110, payment(1, "COMPLETED")),
        change("u", 111, payment(2, amount="11.00")),
        change("u", 112, payment(2, amount="12.00")),  # two changes of one row: the last LSN wins
        change("d", 113, payment(3)),
    ]
    pay(topic.frame(first), 0)
    replayed = topic.frame(second)
    pay(replayed, 1)
    expected = {
        1: ["COMPLETED", "10.50", 110, False],
        2: ["PENDING", "12.00", 112, False],
        3: ["PENDING", "10.50", 113, True],
    }
    checks.equal("payments/insert-update-delete", state(spark), expected)
    row = spark.table(SPEC.table).filter("payment_id = 1").first()
    checks.equal(
        "payments/types-survive-the-envelope",
        [str(row["due_date"]), str(row["payment_date"]), str(row["amount"])],
        ["2026-12-01", "2026-12-02 09:00:00.123456", "10.50"],
    )

    bronze = spark.table(BRONZE).count()
    snapshots = len(operations(spark, BRONZE))
    again = pay(replayed, 1)
    checks.equal(
        "payments/replayed-epoch-adds-no-bronze-rows",
        [again["bronze_appended"], spark.table(BRONZE).count(), len(operations(spark, BRONZE)), state(spark)],
        [False, bronze, snapshots, expected],
        bronze_rows=bronze,
    )

    # A new checkpoint starts again at epoch 0: the epoch number is the same, the events are not.
    fresh = pay(topic.frame([change("c", 120, payment(4))]), 0, stream="check-b")
    checks.equal("payments/new-checkpoint-is-not-a-replay", [fresh["bronze_appended"], 4 in state(spark)], [True, True])


def check_order_does_not_matter(checks: Checks, spark: SparkSession) -> None:
    topic = Topic(spark)
    history = [
        change("c", 200, payment(1)),
        change("u", 201, payment(1, "FAILED")),
        change("u", 202, payment(1, "COMPLETED")),
        change("u", 203, payment(1, "REFUNDED")),
        change("c", 204, payment(2)),
        change("d", 205, payment(2)),
        change("c", 206, payment(3)),
    ]
    pay(topic.frame(history), 0)
    in_order = business_rows(spark)

    pay(topic.frame([*history, *history]), 1)
    pay(topic.frame(history[:4]), 2)
    checks.equal("payments/duplicates-change-nothing", business_rows(spark) == in_order, True, rows=len(in_order))

    drop_scratch(spark)
    for epoch, record in enumerate(reversed(history)):  # the delete of payment 2 arrives before its insert
        pay(topic.frame([record]), epoch)
    checks.equal("payments/reverse-order-gives-the-same-state", business_rows(spark) == in_order, True)
    checks.equal("payments/a-late-insert-does-not-undo-a-delete", state(spark)[2][3], True)
    checks.equal("payments/bronze-only-appends", sorted(set(operations(spark, BRONZE))), ["append"])


def check_poison_messages(checks: Checks, spark: SparkSession) -> None:
    topic = Topic(spark)
    good = change("c", 300, payment(1))
    envelope = json.loads(good[1])
    poison = {
        "null_kafka_value": None,
        "invalid_json_envelope": good[1][:-20],
        "invalid_or_missing_op": json.dumps({k: v for k, v in envelope.items() if k != "op"}),
        "missing_source_lsn": json.dumps(envelope | {"source": {}}),
        "missing_or_invalid_payment_id": json.dumps(envelope | {"after": payment(1) | {"payment_id": "abc"}}),
        "invalid_contract_column_type": json.dumps(envelope | {"after": payment(1) | {"amount": "ten"}}),
    }
    records = [("1", value, {}) for value in poison.values()]
    records += [("1", "not json", {}), ("1", "[1, 2]", {})]
    result = pay(topic.frame([*records, good]), 0, stream="check-dlq")
    checks.equal(
        "payments/poison-goes-to-the-dlq-and-the-rest-arrives",
        [result["dlq"], result["good"], list(state(spark))],
        [len(records), 1, [1]],
    )
    written = spark.read.parquet(f"{common.dlq_path(DLQ)}/stream=check-dlq/epoch=0")
    counts = {r["error_reason"]: r["count"] for r in written.groupBy("error_reason").count().collect()}
    checks.equal("payments/dlq-names-each-reason", counts, {**dict.fromkeys(poison, 1), "invalid_json_envelope": 3})
    kept = {bytes(r["raw_bytes"]).decode() for r in written.filter("raw_bytes IS NOT NULL").collect()}
    checks.equal("payments/dlq-keeps-the-raw-bytes", kept == {v for _, v, _ in records if v is not None}, True)


def check_quarantine(checks: Checks, spark: SparkSession) -> None:
    topic = Topic(spark)
    pay(topic.frame([change("c", 400, payment(1)), change("c", 401, payment(2, amount="-5.00"))]), 0)
    open_rows = [[r["failed_rules"], r["resolution_status"]] for r in spark.table(SPEC.quarantine_table).collect()]
    checks.equal("payments/a-bad-value-is-quarantined", [open_rows, list(state(spark))], [[[["PAY-001"], "OPEN"]], [1]])
    pay(topic.frame([change("u", 402, payment(2, amount="5.00"))]), 1)
    resolved = [r["resolution_status"] for r in spark.table(SPEC.quarantine_table).collect()]
    checks.equal(
        "payments/a-fix-at-source-resolves-it", [resolved, sorted(state(spark))], [["FIXED_AT_SOURCE"], [1, 2]]
    )


def check_maintenance(checks: Checks, spark: SparkSession) -> None:
    topic = Topic(spark)
    epochs = 14
    for epoch in range(epochs):
        pay(topic.frame([change("c", 500 + epoch, payment(epoch + 1))]), epoch)
    before, rows = data_files(spark, BRONZE), sorted(r["_record_id"] for r in spark.table(BRONZE).collect())
    report = maintenance.compact_table(spark, BRONZE)
    after = data_files(spark, BRONZE)
    checks.equal(
        "maintenance/compaction-leaves-at-most-10-files",
        [before >= epochs, after <= 10, sorted(r["_record_id"] for r in spark.table(BRONZE).collect()) == rows],
        [True, True, True],
        files_before=before,
        files_after=after,
        report=report,
    )
    checks.equal("maintenance/epochs-are-still-known", pay(topic.frame([]), 3)["bronze_appended"], False)
    checks.equal(
        "maintenance/a-compacted-epoch-is-not-appended-again",
        common.epoch_committed(spark, BRONZE, payments_job.QUERY_NAME, "check-a", 3),
        True,
    )

    old = spark.table(BRONZE).limit(3).withColumn("_ingested_at", F.lit(datetime.now(UTC) - timedelta(days=120)))
    old.writeTo(BRONZE).append()
    report = maintenance.compact_table(spark, BRONZE, retention_days=90)
    checks.equal(
        "maintenance/retention-drops-whole-days-only",
        [spark.table(BRONZE).count(), operations(spark, BRONZE)[-1], report["expired_rows"]],
        [epochs, "delete", 3],
    )
    checks.equal(
        "maintenance/bronze-history-has-no-overwrite",
        sorted(set(operations(spark, BRONZE))),
        ["append", "delete", "replace"],
    )


def check_cutover(checks: Checks, spark: SparkSession) -> None:
    topic = Topic(spark)
    pay(topic.frame([change("c", 600, payment(1)), change("c", 601, payment(2))]), 0)
    # What the batch path leaves behind: updated_at in microseconds as the version.
    spark.sql(f"UPDATE {SPEC.table} SET _source_version = 1797330216368623")
    pay(topic.frame([change("u", 602, payment(1, "COMPLETED"))]), 1)
    checks.equal("cutover/without-it-cdc-changes-are-lost", state(spark)[1][0], "PENDING")
    try:
        payments_job.refuse_batch_versions(spark, SPEC)
        refused = False
    except SystemExit:
        refused = True
    checks.equal("cutover/the-stream-refuses-to-start-before-it", refused, True)

    moved = cutover_payments.rebase(spark, SPEC.table)["rows"]
    payments_job.refuse_batch_versions(spark, SPEC)
    pay(topic.frame([change("u", 603, payment(1, "COMPLETED"))]), 2)
    checks.equal("cutover/cdc-wins-after-it", [moved, state(spark)[1][0]], [2, "COMPLETED"])
    checks.equal("cutover/a-second-run-finds-nothing", cutover_payments.rebase(spark, SPEC.table)["rows"], 0)


def check_policy_events(checks: Checks, spark: SparkSession) -> None:
    topic = Topic(spark)
    created = event("e-1", "PolicyCreated", None, "PENDING")
    activated = event("e-2", "PolicyActivated", "PENDING", "ACTIVE")
    first = topic.frame([created, activated, activated])
    result = emit(first, 0)
    checks.equal(
        "events/duplicates-in-a-batch-are-dropped-and-counted",
        [result["silver_appended"], result["failed_by_rule"]["EVT-001"]],
        [2, 1],
    )
    again = emit(first, 0)
    checks.equal(
        "events/a-replayed-epoch-is-not-a-duplicate-delivery",
        [again["bronze_appended"], again["failed_by_rule"]["EVT-001"], spark.table(EVENTS_SILVER).count()],
        [False, 1, 2],
    )
    later = emit(topic.frame([created, event("e-3", "PolicyLapsed", "ACTIVE", "LAPSED")]), 1)
    checks.equal(
        "events/a-redelivery-in-a-later-batch-is-dropped-and-counted",
        [later["failed_by_rule"]["EVT-001"], spark.table(EVENTS_SILVER).count(), spark.table(EVENTS_BRONZE).count()],
        [1, 3, 5],
    )

    bad = [
        event("e-4", "PolicyCreated", None, "PENDING", version="99"),
        event("e-5", "PolicyExploded", "ACTIVE", "LAPSED"),
        event("e-6", "PolicyCreated", None, "PENDING", customerId="not-a-number"),
        event("e-7", "PolicyCreated", None, "PENDING", effectiveDate="soon"),
    ]
    result = emit(topic.frame([*bad, event("e-8", "PolicyActivated", "LAPSED", "ACTIVE")]), 2)
    quarantined = {
        json.loads(r["record"])["event_id"]: r["failed_rules"] for r in spark.table(EVENTS_QUARANTINE).collect()
    }
    checks.equal(
        "events/unknown-versions-and-bad-payloads-are-quarantined",
        [{k: "EVT-002" in v for k, v in quarantined.items()}, spark.table(EVENTS_BRONZE).count()],
        [dict.fromkeys(("e-4", "e-5", "e-6", "e-7"), True), 10],
    )
    silver_ids = sorted(r["event_id"] for r in spark.table(EVENTS_SILVER).collect())
    checks.equal(
        "events/an-invalid-transition-is-counted-not-rejected",
        [result["failed_by_rule"]["EVT-003"] >= 1, silver_ids],
        [True, ["e-1", "e-2", "e-3", "e-8"]],
    )

    key, value, headers = created
    no_id = {k: v for k, v in headers.items() if k != "event_id"}
    poison = [
        (key, "not json", headers | {"event_id": "p-1"}),
        (key, value, no_id),
        (key, value, headers | {"event_id": "p-2", "event_version": "one"}),
        (key, value, headers | {"event_id": "p-3", "occurred_at": "yesterday"}),
        (key, None, headers | {"event_id": "p-4"}),
    ]
    result = emit(topic.frame([*poison, event("e-9", "PolicyExpired", "ACTIVE", "EXPIRED")]), 3)
    checks.equal("events/poison-goes-to-the-dlq", [result["dlq"], result["silver_appended"]], [len(poison), 1])
    checks.equal("events/bronze-only-appends", sorted(set(operations(spark, EVENTS_BRONZE))), ["append"])
    amount = spark.table(EVENTS_SILVER).filter("event_id = 'e-1'").first()["premium_amount"]
    checks.equal("events/money-survives", str(amount), "120.50")


def check_batch_equivalence(checks: Checks, spark: SparkSession) -> None:
    """Debezium's snapshot plus streaming gives what the M3 batch path gives (§18 M4).

    The batch side is computed from the batch Bronze files with the M3 code, not read from an old
    table. A payment that changed after its last batch extraction is newer in Silver: it is
    counted, and must be there, but only equal versions (same ``updated_at``) can be equal rows.
    """
    contract = contracts.load("payment.payments")
    with MetadataStore() as metadata:
        files = loader.bronze_uris(metadata.committed_batches("payment", "payments"))
    if not files:
        checks.equal("equivalence/cdc-equals-batch", "no batch Bronze of payments: nothing to compare", "SKIPPED")
        checks.results[-1]["status"] = "SKIPPED"
        return
    raw = spark.read.parquet(*files)
    rules = dq_rules.for_entity("payments")
    batch = engine.with_checks(loader.prepare(SPECS["payments"], raw), rules).filter(F.col(engine.ERROR_OK))
    batch = batch.select(*contract.column_names).cache()
    silver = spark.table(SPECS["payments"].table)
    not_cdc = silver.filter((F.col("_source_version") == 0) | (F.col("_source_version") >= 10**15)).count()
    live = silver.filter(~F.col("_is_deleted")).select(*contract.column_names)
    missing = batch.join(silver, "payment_id", "left_anti").count()
    changed = batch.alias("b").join(live.alias("s"), "payment_id").filter("b.updated_at <> s.updated_at").count()
    same = batch.join(live.select("payment_id", "updated_at"), ["payment_id", "updated_at"], "left_semi").select(
        *contract.column_names
    )
    differing = same.exceptAll(live).count()
    compared = same.count()
    checks.equal(
        "equivalence/cdc-equals-batch",
        [missing, differing, not_cdc, compared > 0],
        [0, 0, 0, True],
        batch_rows=batch.count(),
        compared=compared,
        changed_since_the_batch=changed,
    )


def main() -> int:
    spark = SparkSession.builder.appName("edl-streaming-checks").getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    checks = Checks()
    for check in (
        check_changes_and_replay,
        check_order_does_not_matter,
        check_poison_messages,
        check_quarantine,
        check_maintenance,
        check_cutover,
        check_policy_events,
        check_batch_equivalence,
    ):
        checks.run(check, spark)
    drop_scratch(spark)
    spark.stop()
    return 1 if any(result["status"] == "FAILED" for result in checks.results) else 0


if __name__ == "__main__":
    sys.exit(main())
