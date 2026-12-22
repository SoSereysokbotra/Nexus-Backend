"""Replay chosen dead-letter records once, with a corrected payload, to the original topic (spec §5.2, F7).

Run inside the Spark container after inspecting the DLQ (``s3a://bronze/_dlq/<dlq_name>/``):

    SPARK_STORAGE_ROLE=STREAMING docker compose --profile spark,catalog,lake,streaming run --rm --no-deps \\
        -e SPARK_MASTER=local[2] spark /opt/edl/processing/streaming/replay_dlq.py --dlq-name payments_cdc \\
        --record-id stream=<stream-id>/epoch=<epoch>/partition=<p>/offset=<o> \\
        --payload '{"before": null, "after": {...}, "op": "c", "source": {"lsn": 123}}'

Rules (spec §5.2; how to use it: docs/runbooks/rb-dlq.md):
- replay only explicit record IDs (stream, epoch, partition, offset from the DLQ path and row);
- preserve original provenance: the original topic, partition, offset, error reason, batch id and
  original payload SHA-256 travel as Kafka headers, and one ledger row is recorded;
- validate the corrected payload before any record is produced: a fast pre-check here, then the
  stream's own ``parse_events``, which decides;
- allow only one replay attempt per record ID: the ledger row is written before the send, so a
  failed send leaves the record blocked for a person to decide, never sent twice;
- send the record to the original topic and let the normal stream apply its idempotent logic.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import sys
from collections.abc import Callable, Iterable, Sequence
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from processing.common import paths
from processing.streaming import common

SUPPORTED_DLQ = ("payments_cdc",)
STREAM_RE = re.compile(r"^[A-Za-z0-9-]+$")
INT_RE = re.compile(r"^-?\d+$")
TIMESTAMP_MICROS_RE = re.compile(r"^-?\d{13,18}$")
DATE_DAYS_RE = re.compile(r"^-?\d{1,6}$")
REQUIRED_FIELDS = ("policy_id", "customer_id", "amount", "currency", "due_date", "created_at", "updated_at")


class ReplayError(ValueError):
    """The replay request is invalid or was already used; nothing is produced."""


def replay_ledger_path(dlq_name: str) -> str:
    """``s3a://bronze/_dlq_replays/<dlq_name>``: one row per record ID that was replayed."""
    return paths.layer("BUCKET_BRONZE", "_dlq_replays", dlq_name)


def parse_record_id(text: str) -> dict[str, Any]:
    """Parse ``stream=<id>/epoch=<n>/partition=<p>/offset=<o>`` into its four parts."""
    parts: dict[str, str] = {}
    for item in text.split("/"):
        if "=" not in item:
            raise ReplayError(f"invalid record ID {text!r}: expected key=value parts separated by '/'")
        key, _, value = item.partition("=")
        if key in parts:
            raise ReplayError(f"invalid record ID {text!r}: duplicate key {key!r}")
        parts[key] = value
    required = {"stream", "epoch", "partition", "offset"}
    if set(parts) != required:
        raise ReplayError(f"invalid record ID {text!r}: expected keys {sorted(required)}, got {sorted(parts)}")
    if not STREAM_RE.match(parts["stream"]):
        raise ReplayError(f"invalid record ID {text!r}: bad stream {parts['stream']!r}")
    for key in ("epoch", "partition", "offset"):
        if not INT_RE.match(parts[key]):
            raise ReplayError(f"invalid record ID {text!r}: {key} is not an integer")
    partition = int(parts["partition"])
    offset = int(parts["offset"])
    if partition < 0 or offset < 0:
        raise ReplayError(f"invalid record ID {text!r}: partition and offset must be non-negative")
    return {
        "stream": parts["stream"],
        "epoch": parts["epoch"],
        "partition": partition,
        "offset": offset,
        "record_id": text,
    }


def _as_text(value: Any) -> str | None:
    """A JSON value as text, the way Spark's from_json turns a string field into text."""
    if value is None:
        return None
    if isinstance(value, bool):
        return None
    if isinstance(value, str):
        return value
    if isinstance(value, (int, float)):
        return str(value)
    return None


def _try_bigint(value: Any) -> int | None:
    text = _as_text(value)
    if text is None:
        return None
    text = text.strip()
    if not INT_RE.match(text):
        return None
    try:
        return int(text)
    except ValueError:
        return None


def _parse_timestamp(value: Any) -> datetime | None:
    """ISO-8601 or epoch-microseconds text; ``None`` when it is neither."""
    text = _as_text(value)
    if text is None:
        return None
    text = text.strip()
    if TIMESTAMP_MICROS_RE.match(text):
        try:
            return datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=int(text))
        except OverflowError:
            return None
    try:
        parsed = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)


def _parse_date(value: Any) -> date | None:
    """ISO date or days since 1970-01-01; ``None`` when it is neither."""
    text = _as_text(value)
    if text is None:
        return None
    text = text.strip()
    if DATE_DAYS_RE.match(text):
        try:
            return date(1970, 1, 1) + timedelta(days=int(text))
        except OverflowError:
            return None
    try:
        return date.fromisoformat(text)
    except ValueError:
        return None


def validate_payments_payload(payload: str) -> dict[str, Any]:
    """Validate one corrected payments CDC payload with the stream's parse rules.

    Returns ``{"op", "lsn", "payment_id"}``. Raises :class:`ReplayError` with the
    stream's error reason when the payload would go to the DLQ again.
    """
    if payload is None:
        raise ReplayError("invalid corrected payload: null_kafka_value")
    try:
        parsed = json.loads(payload)
    except (TypeError, ValueError) as exc:
        raise ReplayError(f"invalid corrected payload: invalid_json_envelope ({exc})") from exc
    # The stream unwraps with get_json_object(raw, "$.payload"): an object or a string under
    # "payload" both become the envelope; a null "payload" leaves the whole message.
    if isinstance(parsed, dict) and parsed.get("payload") is not None:
        inner = parsed["payload"]
        if isinstance(inner, str):
            try:
                parsed = json.loads(inner)
            except ValueError as exc:
                raise ReplayError(f"invalid corrected payload: invalid_json_envelope ({exc})") from exc
        else:
            parsed = inner
    if not isinstance(parsed, dict):
        raise ReplayError("invalid corrected payload: invalid_json_envelope (not a JSON object)")

    op = parsed.get("op")
    if op not in ("c", "u", "d", "r"):
        raise ReplayError("invalid corrected payload: invalid_or_missing_op")
    source = parsed.get("source")
    lsn = source.get("lsn") if isinstance(source, dict) else None
    if isinstance(lsn, bool) or not isinstance(lsn, int):
        raise ReplayError("invalid corrected payload: missing_source_lsn")

    row = parsed.get("before") if op == "d" else parsed.get("after")
    if not isinstance(row, dict):
        raise ReplayError("invalid corrected payload: missing_or_invalid_payment_id")
    payment_id = _try_bigint(row.get("payment_id"))
    if payment_id is None:
        raise ReplayError("invalid corrected payload: missing_or_invalid_payment_id")

    if op != "d":
        if _try_bigint(row.get("policy_id")) is None or _try_bigint(row.get("customer_id")) is None:
            raise ReplayError("invalid corrected payload: invalid_contract_column_type")
        amount_text = _as_text(row.get("amount"))
        if amount_text is None:
            raise ReplayError("invalid corrected payload: invalid_contract_column_type")
        try:
            amount = Decimal(amount_text.strip())
        except (InvalidOperation, ValueError) as exc:
            raise ReplayError("invalid corrected payload: invalid_contract_column_type") from exc
        if not amount.is_finite() or abs(amount) >= Decimal("10000000000"):
            raise ReplayError("invalid corrected payload: invalid_contract_column_type")
        if _as_text(row.get("currency")) is None:
            raise ReplayError("invalid corrected payload: invalid_contract_column_type")
        if _parse_date(row.get("due_date")) is None:
            raise ReplayError("invalid corrected payload: invalid_contract_column_type")
        if row.get("payment_date") is not None and _parse_timestamp(row.get("payment_date")) is None:
            raise ReplayError("invalid corrected payload: invalid_contract_column_type")
        if _parse_timestamp(row.get("created_at")) is None or _parse_timestamp(row.get("updated_at")) is None:
            raise ReplayError("invalid corrected payload: invalid_contract_column_type")
    return {"op": op, "lsn": lsn, "payment_id": payment_id}


def _sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def build_replay_headers(
    record: dict[str, Any], corrected_payload: str, *, replayed_at: datetime
) -> list[tuple[str, bytes]]:
    """Kafka headers that carry the original DLQ provenance onto the replayed record."""
    raw_bytes = record.get("raw_bytes")
    if raw_bytes is not None:
        original_text = bytes(raw_bytes).decode("utf-8", errors="replace")
    else:
        original_text = record.get("raw_payload") or ""
    headers = [
        ("edl.replay.record_id", str(record["record_id"])),
        ("edl.replay.dlq", str(record["dlq_name"])),
        ("edl.replay.source_topic", str(record["topic"])),
        ("edl.replay.source_partition", str(record["partition"])),
        ("edl.replay.source_offset", str(record["offset"])),
        ("edl.replay.source_error_reason", str(record["error_reason"])),
        ("edl.replay.source_batch_id", str(record["_batch_id"])),
        ("edl.replay.original_sha256", _sha256_bytes(original_text.encode("utf-8"))),
        ("edl.replay.corrected_sha256", _sha256_bytes(corrected_payload.encode("utf-8"))),
        ("edl.replay.replayed_at", replayed_at.isoformat(timespec="seconds")),
        ("edl.replay.attempt", "1"),
    ]
    return [(key, value.encode("utf-8")) for key, value in headers]


def ledger_contains(record_ids: Iterable[str], record_id: str) -> bool:
    """True when the record ID already has a replay attempt."""
    return record_id in set(record_ids)


def ensure_replay_allowed(record_ids: Iterable[str], record_id: str) -> None:
    """Allow one replay attempt per record ID."""
    if ledger_contains(record_ids, record_id):
        raise ReplayError(f"record {record_id} was already replayed; only one replay attempt is allowed")


def build_ledger_row(
    *,
    record: dict[str, Any],
    corrected_payload: str,
    headers: Sequence[tuple[str, bytes]],
    replayed_at: datetime,
) -> dict[str, Any]:
    """The ledger row that records one replay attempt."""
    return {
        "record_id": str(record["record_id"]),
        "dlq_name": str(record["dlq_name"]),
        "stream": str(record["stream"]),
        "epoch": str(record["epoch"]),
        "partition": int(record["partition"]),
        "offset": int(record["offset"]),
        "original_topic": str(record["topic"]),
        "original_error_reason": str(record["error_reason"]),
        "original_payload_sha256": _sha256_bytes(
            (
                bytes(record["raw_bytes"]).decode("utf-8", errors="replace")
                if record.get("raw_bytes") is not None
                else str(record.get("raw_payload") or "")
            ).encode("utf-8")
        ),
        "corrected_payload_sha256": _sha256_bytes(corrected_payload.encode("utf-8")),
        "replayed_at": replayed_at,
        "headers_json": json.dumps([[key, value.decode("utf-8")] for key, value in headers], separators=(",", ":")),
    }


# ------------------------------------------------------------------ Spark side


def _ledger_record_ids(spark: Any, path: str) -> set[str]:
    from pyspark.sql.utils import AnalysisException

    try:
        rows = spark.read.parquet(path).select("record_id").collect()
    except AnalysisException:
        return set()
    return {row["record_id"] for row in rows}


def _dlq_record(spark: Any, *, dlq_name: str, ref: dict[str, Any]) -> dict[str, Any]:
    from pyspark.sql.utils import AnalysisException

    path = f"{common.dlq_path(dlq_name)}/stream={ref['stream']}/epoch={ref['epoch']}"
    try:
        rows = (
            spark.read.parquet(path)
            .filter(f"partition = {int(ref['partition'])} AND offset = {int(ref['offset'])}")
            .collect()
        )
    except AnalysisException as exc:
        raise ReplayError(f"no DLQ record found at {path} for {ref['record_id']}") from exc
    if len(rows) != 1:
        raise ReplayError(f"expected one DLQ record for {ref['record_id']}, found {len(rows)}")
    row = rows[0].asDict(recursive=True)
    if not row.get("topic"):
        raise ReplayError(f"DLQ record {ref['record_id']} has no original topic")
    row.update(
        {
            "record_id": ref["record_id"],
            "dlq_name": dlq_name,
            "stream": ref["stream"],
            "epoch": ref["epoch"],
            "partition": int(ref["partition"]),
            "offset": int(ref["offset"]),
        }
    )
    return row


def _append_ledger(spark: Any, path: str, row: dict[str, Any]) -> None:
    from pyspark.sql.types import LongType, StringType, StructField, StructType, TimestampType

    schema = StructType(
        [
            StructField("record_id", StringType()),
            StructField("dlq_name", StringType()),
            StructField("stream", StringType()),
            StructField("epoch", StringType()),
            StructField("partition", LongType()),
            StructField("offset", LongType()),
            StructField("original_topic", StringType()),
            StructField("original_error_reason", StringType()),
            StructField("original_payload_sha256", StringType()),
            StructField("corrected_payload_sha256", StringType()),
            StructField("replayed_at", TimestampType()),
            StructField("headers_json", StringType()),
        ]
    )
    spark.createDataFrame([tuple(row[name] for name in schema.names)], schema).write.mode("append").parquet(path)


def record_then_send(*, record_id: str, append_ledger: Callable[[], None], send: Callable[[], None]) -> None:
    """Write the ledger row, then send: a record is never sent without a ledger row.

    If the send fails after the row is written, the record stays blocked (a second replay is
    refused) and a person decides what to do: check the topic for the record, then remove the
    ledger row by hand only if it was not sent.
    """
    append_ledger()
    try:
        send()
    except Exception as exc:
        raise ReplayError(
            f"the send of {record_id} failed after its ledger row was written, so the record is now "
            "blocked: check the original topic for it before any manual action (docs/runbooks/rb-dlq.md). "
            f"Cause: {type(exc).__name__}: {exc}"
        ) from exc


def check_with_stream_parser(spark: Any, record: dict[str, Any], corrected_payload: str) -> None:
    """Run the corrected record through the stream's own ``parse_events``: it must give 1 good row.

    The pre-check in :func:`validate_payments_payload` is fast but a copy; this one is the
    stream's code, so a record that passes here is one the stream accepts.
    """
    from pyspark.sql.types import BinaryType, IntegerType, LongType, StringType, StructField, StructType, TimestampType

    from ingestion import contracts
    from processing.silver import specs as silver_specs
    from processing.streaming import stream_payments_cdc

    schema = StructType(
        [
            StructField("key", BinaryType()),
            StructField("value", BinaryType()),
            StructField("topic", StringType()),
            StructField("partition", IntegerType()),
            StructField("offset", LongType()),
            StructField("timestamp", TimestampType()),
        ]
    )
    raw_key = record.get("raw_key")
    frame = spark.createDataFrame(
        [
            (
                None if raw_key is None else bytearray(str(raw_key).encode("utf-8")),
                bytearray(corrected_payload.encode("utf-8")),
                str(record["topic"]),
                int(record["partition"]),
                int(record["offset"]),
                datetime.now(UTC).replace(tzinfo=None),
            )
        ],
        schema,
    )
    contract = contracts.load(silver_specs.SPECS["payments"].contract)
    good, bad = stream_payments_cdc.parse_events(frame, batch_id="replay-check", contract=contract)
    reasons = [row["error_reason"] for row in bad.select("error_reason").collect()]
    if reasons or good.count() != 1:
        raise ReplayError(f"invalid corrected payload: the stream parser refuses it ({', '.join(reasons) or 'no row'})")


def replay(
    *,
    dlq_name: str,
    record_id: str,
    corrected_payload: str,
    bootstrap_servers: str,
    spark: Any | None = None,
) -> dict[str, Any]:
    """Validate, record the ledger row, then send once to the original topic. Returns the ledger row."""
    if dlq_name not in SUPPORTED_DLQ:
        raise ReplayError(f"unsupported DLQ {dlq_name!r}; supported: {', '.join(SUPPORTED_DLQ)}")
    ref = parse_record_id(record_id)
    validate_payments_payload(corrected_payload)

    if spark is None:
        from pyspark.sql import SparkSession

        spark = SparkSession.builder.appName("edl-replay-dlq").getOrCreate()
        spark.sparkContext.setLogLevel("WARN")

    ledger_path = replay_ledger_path(dlq_name)
    ensure_replay_allowed(_ledger_record_ids(spark, ledger_path), ref["record_id"])
    record = _dlq_record(spark, dlq_name=dlq_name, ref=ref)
    check_with_stream_parser(spark, record, corrected_payload)

    replayed_at = datetime.now(UTC).replace(tzinfo=None)
    headers = build_replay_headers(record, corrected_payload, replayed_at=replayed_at.replace(tzinfo=UTC))
    target_topic = str(record["topic"])
    raw_key = record.get("raw_key")
    key_bytes = None if raw_key is None else str(raw_key).encode("utf-8")
    value_bytes = corrected_payload.encode("utf-8")
    row = build_ledger_row(record=record, corrected_payload=corrected_payload, headers=headers, replayed_at=replayed_at)

    from pyspark.sql.types import ArrayType, BinaryType, StringType, StructField, StructType

    schema = StructType(
        [
            StructField("key", BinaryType()),
            StructField("value", BinaryType()),
            StructField(
                "headers",
                ArrayType(StructType([StructField("key", StringType()), StructField("value", BinaryType())])),
            ),
        ]
    )

    def send() -> None:
        out = spark.createDataFrame([(key_bytes, value_bytes, headers)], schema)
        (
            out.write.format("kafka")
            .option("kafka.bootstrap.servers", bootstrap_servers)
            .option("topic", target_topic)
            .save()
        )

    record_then_send(
        record_id=ref["record_id"],
        append_ledger=lambda: _append_ledger(spark, ledger_path, row),
        send=send,
    )
    return row | {"headers": [[key, value.decode("utf-8")] for key, value in headers]}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Replay one chosen DLQ record once, corrected, to its original topic.")
    parser.add_argument("--dlq-name", required=True, help="DLQ name, e.g. payments_cdc")
    parser.add_argument(
        "--record-id",
        required=True,
        help="explicit record ID: stream=<id>/epoch=<n>/partition=<p>/offset=<o>",
    )
    parser.add_argument("--payload", required=True, help="corrected payload JSON (same envelope shape as the source)")
    parser.add_argument(
        "--bootstrap-servers",
        default=os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092"),
    )
    args = parser.parse_args(argv)
    common.configure_logging()
    try:
        row = replay(
            dlq_name=args.dlq_name,
            record_id=args.record_id,
            corrected_payload=args.payload,
            bootstrap_servers=args.bootstrap_servers,
        )
    except ReplayError as exc:
        print(f"replay refused: {exc}", file=sys.stderr)
        return 2
    print(json.dumps({"status": "REPLAYED", **row}, default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
