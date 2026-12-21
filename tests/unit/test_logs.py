"""Unit tests for the shared JSON logging module (spec §12.3)."""

from __future__ import annotations

import io
import json
import logging
from contextlib import contextmanager
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from uuid import UUID

import pytest

from ingestion import logs


@contextmanager
def captured(name: str = "ingestion.test"):
    """A logger with the JSON formatter on a StringIO buffer."""
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(logs.JsonFormatter())
    logger = logging.getLogger(name)
    old_level, old_propagate = logger.level, logger.propagate
    logger.setLevel(logging.INFO)
    logger.propagate = False
    logger.addHandler(handler)
    try:
        yield logger, stream
    finally:
        logger.removeHandler(handler)
        logger.setLevel(old_level)
        logger.propagate = old_propagate


def lines(stream: io.StringIO) -> list[dict]:
    raw = stream.getvalue().splitlines()
    assert len(raw) == 1, raw
    return [json.loads(line) for line in raw]


def test_line_is_valid_json_with_context():
    with (
        captured() as (logger, stream),
        logs.bind(
            pipeline="silver.customers",
            batch_id="a1b2c3d4",
            entity="customers",
            run_id="run-1",
            pipeline_run_id="airflow-1",
        ),
    ):
        logger.info("loaded %s rows", 7)
    line = lines(stream)[0]
    assert line["message"] == "loaded 7 rows"
    assert line["level"] == "INFO"
    assert line["logger"] == "ingestion.test"
    assert line["pipeline"] == "silver.customers"
    assert line["batch_id"] == "a1b2c3d4"
    assert line["entity"] == "customers"
    assert line["run_id"] == "run-1"
    assert line["pipeline_run_id"] == "airflow-1"
    assert line["timestamp"].endswith("Z")
    datetime.fromisoformat(line["timestamp"].replace("Z", "+00:00"))
    assert "event" not in line


def test_missing_fields_are_null():
    with captured() as (logger, stream):
        logger.info("plain")
    line = lines(stream)[0]
    for name in logs.CONTEXT_FIELDS:
        assert name in line
        assert line[name] is None


def test_context_set_nested_and_restored():
    with captured() as (logger, stream):
        with logs.bind(pipeline="gold.claims", entity="claims", run_id="r1", pipeline_run_id="air-1"):
            with logs.bind(batch_id="b1", entity="claims_v2"):
                assert logs.current_context() == {
                    "pipeline": "gold.claims",
                    "batch_id": "b1",
                    "entity": "claims_v2",
                    "run_id": "r1",
                    "pipeline_run_id": "air-1",
                }
            assert logs.current_context() == {
                "pipeline": "gold.claims",
                "batch_id": None,
                "entity": "claims",
                "run_id": "r1",
                "pipeline_run_id": "air-1",
            }
            logger.info("inner")
        assert logs.current_context() == {name: None for name in logs.CONTEXT_FIELDS}
        with pytest.raises(RuntimeError), logs.bind(pipeline="failed.block"):
            raise RuntimeError("boom")
        assert logs.current_context() == {name: None for name in logs.CONTEXT_FIELDS}
    lines(stream)


def test_exception_stays_inside_one_json_line():
    with (
        captured() as (logger, stream),
        logs.bind(pipeline="extract.claims", batch_id="b1", entity="claims", pipeline_run_id="air-1"),
    ):
        try:
            raise ZeroDivisionError("boom")
        except ZeroDivisionError:
            logger.exception("extraction failed")
    raw = stream.getvalue()
    assert len(raw.splitlines()) == 1
    line = lines(stream)[0]
    assert line["message"] == "extraction failed"
    assert "ZeroDivisionError" in line["exception"]
    assert "Traceback" in line["exception"]
    assert line["batch_id"] == "b1"
    assert line["run_id"] is None


def test_non_json_values_are_encoded():
    with captured() as (logger, stream):
        logs.event(
            logger,
            "types",
            day=date(2026, 12, 21),
            at=datetime(2026, 12, 21, 10, 15, 30, tzinfo=UTC),
            amount=Decimal("12.34"),
            ident=UUID("12345678-1234-5678-1234-567812345678"),
            path=Path("a/b/c"),
            data=b"raw bytes",
            tags={"b", "a"},
        )
    line = lines(stream)[0]
    assert line["event"] == "types"
    assert line["day"] == "2026-12-21"
    assert line["at"] == "2026-12-21T10:15:30+00:00"
    assert line["amount"] == "12.34"
    assert line["ident"] == "12345678-1234-5678-1234-567812345678"
    assert line["path"] == str(Path("a/b/c"))
    assert line["data"] == "<9 bytes>"
    assert line["tags"] == ["a", "b"]


def test_event_field_wins_over_context_and_keys_are_not_duplicated():
    with (
        captured() as (logger, stream),
        logs.bind(
            pipeline="ctx.pipeline",
            batch_id="ctx-batch",
            entity="ctx-entity",
            run_id="ctx-run",
            pipeline_run_id="ctx-air",
        ),
    ):
        logs.event(
            logger,
            "stream_micro_batch",
            pipeline="event.pipeline",
            timestamp="not-a-timestamp",
            level="BAD",
            logger="other.logger",
            name="wrong.name",
            event="wrong.event",
            message="wrong message",
            extra=1,
            stream="payments_cdc",
        )
    raw = stream.getvalue()
    line = lines(stream)[0]
    assert line["event"] == "stream_micro_batch"
    assert line["pipeline"] == "event.pipeline"
    assert line["entity"] == "ctx-entity"
    assert line["batch_id"] == "ctx-batch"
    assert line["run_id"] == "ctx-run"
    assert line["pipeline_run_id"] == "ctx-air"
    assert line["level"] == "INFO"
    assert line["logger"] == "ingestion.test"
    assert line["timestamp"] != "not-a-timestamp"
    assert line["timestamp"].endswith("Z")
    assert "message" not in line
    assert "name" not in line
    assert line["stream"] == "payments_cdc"
    assert line["extra"] == 1
    for key in ("timestamp", "level", "logger", "event"):
        assert raw.count(f'"{key}"') == 1, key


def test_event_field_names_that_match_parameters_do_not_crash():
    with captured() as (logger, stream):
        logs.event(logger, "real_event", logger="field", name="field", level="field")
    line = lines(stream)[0]
    assert line["event"] == "real_event"
    assert line["logger"] == "ingestion.test"
    assert line["level"] == "INFO"
    assert "name" not in line


def test_passwords_and_connection_strings_are_scrubbed():
    with captured() as (logger, stream):
        dsn = "postgresql://app:supersecret@db:5432/app"
        logger.info("connect failed for %s password=hunter2 token: abc123", dsn)
        logs.event(
            logger,
            "config",
            dsn="redis://user:redispass@cache:6379/0",
            password="topsecret",
            nested={"secret": "nested-secret", "api_key": "k-123", "deeper": {"password": "deep-secret"}},
        )
        try:
            raise RuntimeError(f"cannot reach {dsn}")
        except RuntimeError:
            logger.exception("request failed for %s", dsn)
    raw = stream.getvalue()
    for secret in (
        "supersecret",
        "hunter2",
        "abc123",
        "redispass",
        "topsecret",
        "nested-secret",
        "k-123",
        "deep-secret",
    ):
        assert secret not in raw, secret
    assert "postgresql://***@db:5432/app" in raw
    assert "***@cache:6379/0" in raw
    config = next(json.loads(line) for line in raw.splitlines() if '"event":"config"' in line)
    assert config["nested"] == {"secret": "***", "api_key": "***", "deeper": {"password": "***"}}


def test_auth_schemes_and_quoted_keys_are_masked_whole():
    with captured() as (logger, stream):
        logger.info("header Authorization: Bearer bearer-secret-1 sent")
        logger.info("header Authorization: ApiKey apikey-secret-2 sent")
        logger.info("body {'password': 'quoted-secret-3', \"secret\": \"quoted-secret-4\"}")
    raw = stream.getvalue()
    for secret in ("bearer-secret-1", "apikey-secret-2", "quoted-secret-3", "quoted-secret-4"):
        assert secret not in raw, secret
    messages = [json.loads(line)["message"] for line in raw.splitlines()]
    assert any("Authorization: ***" in message for message in messages)
    assert any("'password': ***" in message for message in messages)
    assert any('"secret": ***' in message for message in messages)


def test_postgres_detail_and_context_are_removed():
    error = (
        'duplicate key value violates unique constraint "customers_pkey"\n'
        "DETAIL:  Key (email)=(alice@example.com) already exists.\n"
        'CONTEXT:  SQL statement "INSERT INTO silver.customers ..."\n'
    )
    text = logs.scrub_text(error)
    assert "duplicate key value violates unique constraint" in text
    assert "DETAIL:" not in text
    assert "CONTEXT:" not in text
    assert "alice@example.com" not in text
    assert "Key (email)" not in text

    with captured() as (logger, stream):
        try:
            raise ValueError(error)
        except ValueError:
            logger.exception("could not load row")
    raw = stream.getvalue()
    assert "DETAIL:" not in raw
    assert "CONTEXT:" not in raw
    assert "alice@example.com" not in raw
    assert "***@***" in raw or "Key (email)" not in raw
    lines(stream)


def test_email_is_masked_everywhere():
    with captured() as (logger, stream):
        logger.info("row for alice@example.com is bad")
        logs.event(logger, "row", contact="bob.smith+test@example.co.uk", nested={"note": "mail carol@example.org"})
        try:
            raise RuntimeError("failed for dave@example.net")
        except RuntimeError:
            logger.exception("bad row")
    raw = stream.getvalue()
    for email in ("alice@example.com", "bob.smith+test@example.co.uk", "carol@example.org", "dave@example.net"):
        assert email not in raw
    assert "***@***" in raw


def test_configure_sets_info_only_for_our_loggers():
    root = logging.getLogger()
    old_handlers = list(root.handlers)
    old_root_level = root.level
    old_levels = {name: logging.getLogger(name).level for name in (*logs.OUR_LOGGERS, "botocore", "httpx")}
    stream = io.StringIO()
    try:
        logs.configure(stream=stream)
        assert root.level == logging.WARNING
        for name in logs.OUR_LOGGERS:
            assert logging.getLogger(name).level == logging.INFO
        assert logging.getLogger("botocore").getEffectiveLevel() == logging.WARNING
        assert logging.getLogger("httpx").getEffectiveLevel() == logging.WARNING

        logging.getLogger("botocore").info("noisy third party line")
        logging.getLogger("ingestion.extract").info("our line")
        out = stream.getvalue().splitlines()
        assert len(out) == 1, out
        assert json.loads(out[0])["logger"] == "ingestion.extract"
    finally:
        for handler in list(root.handlers):
            if getattr(handler, "_edl_json", False):
                root.removeHandler(handler)
        root.handlers[:] = old_handlers
        root.setLevel(old_root_level)
        for name, level in old_levels.items():
            logging.getLogger(name).setLevel(level)
