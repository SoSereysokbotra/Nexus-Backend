"""One-line JSON logs for the Python jobs (spec §12.3).

Every log line is one JSON object with the same fields, so one batch can be followed
across jobs:

    timestamp, level, logger, event or message,
    pipeline, batch_id, entity, run_id, pipeline_run_id

Standard library only, so Airflow, Spark and host runs can all import it. ``configure()``
is called only from a job's ``main()``; importing this module never changes logging.

``pipeline_run_id`` is the Airflow run id when the job is orchestrated, otherwise null.
``run_id`` is the job's own run id (the Silver run id, the stream micro-batch id, or the
Airflow run id for extract, external and gold). A field that does not apply is null.

When an event field and the bound context share a key, the event field wins. The
reserved keys ``timestamp``, ``level``, ``logger``, ``event``, ``message`` and ``name``
always come from the formatter; an extra field with one of those names is ignored.
"""

from __future__ import annotations

import contextvars
import json
import logging
import re
import sys
import traceback
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from datetime import UTC, date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import UUID

CONTEXT_FIELDS = ("pipeline", "batch_id", "entity", "run_id", "pipeline_run_id")
STRUCTURAL_FIELDS = ("timestamp", "level", "logger", "event", "message", "name")

# Our job loggers are INFO; everything else (py4j, httpx, botocore, ...) stays WARNING.
OUR_LOGGERS = ("ingestion", "processing")

# Key names whose values are never written to a log line.
SENSITIVE_KEYS = frozenset(
    {
        "password",
        "passwd",
        "pwd",
        "secret",
        "secret_key",
        "token",
        "api_key",
        "apikey",
        "authorization",
        "access_key",
        "email",
    }
)

_DEFAULT_CONTEXT: dict[str, str | None] = {name: None for name in CONTEXT_FIELDS}
_context: contextvars.ContextVar[dict[str, str | None]] = contextvars.ContextVar(
    "edl_log_context", default=_DEFAULT_CONTEXT
)

# scheme://user:password@host -> scheme://***@host
_URL_CREDENTIALS = re.compile(r"([a-zA-Z][a-zA-Z0-9+.-]*://)([^/\s:@]+):([^/\s@]+)@")
# password=..., token: ..., secret_key = ...
_KEY_VALUE_SECRET = re.compile(
    r"(?i)(['\"]?)\b(password|passwd|pwd|secret|secret_key|token|api[_-]?key|access[_-]?key|authorization)\b(['\"]?)"
    r"(\s*[=:]\s*)(?:(?:bearer|basic|apikey|token)\s+)?(\"[^\"]*\"|'[^']*'|\S+)"
)
# PostgreSQL error detail lines hold row values (for example "Key (email)=(...)").
_PG_DETAIL_LINE = re.compile(r"(?m)^[ \t]*(?:DETAIL|CONTEXT):[^\r\n]*(?:\r?\n)?")
_EMAIL = re.compile(r"[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}")
_MASK = "***"


def scrub_text(text: str) -> str:
    """Remove credentials, PostgreSQL detail lines and email addresses from text."""
    text = _PG_DETAIL_LINE.sub("", text)
    text = _URL_CREDENTIALS.sub(r"\1***@", text)
    text = _KEY_VALUE_SECRET.sub(r"\1\2\3\4***", text)
    return _EMAIL.sub("***@***", text)


def _json_default(value: Any) -> Any:
    """Text for values that JSON does not know (dates, Decimals, paths, ...)."""
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (Decimal, UUID, Path)):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return f"<{len(value)} bytes>"
    if isinstance(value, (set, frozenset)):
        return sorted((_json_default(item) for item in value), key=str)
    return str(value)


def current_context() -> dict[str, str | None]:
    """The five context fields as they are set now (missing fields are None)."""
    return dict(_context.get())


@contextmanager
def bind(
    *,
    pipeline: str | None = None,
    batch_id: str | None = None,
    entity: str | None = None,
    run_id: str | None = None,
    pipeline_run_id: str | None = None,
) -> Iterator[None]:
    """Set context fields for a block of work; a None argument keeps the outer value."""
    values = _context.get()
    merged = dict(values)
    for name, value in (
        ("pipeline", pipeline),
        ("batch_id", batch_id),
        ("entity", entity),
        ("run_id", run_id),
        ("pipeline_run_id", pipeline_run_id),
    ):
        if value is not None:
            merged[name] = value
    token = _context.set(merged)
    try:
        yield
    finally:
        _context.reset(token)


def event(logger: logging.Logger, name: str, /, *, log_level: int = logging.INFO, **fields: Any) -> None:
    """Log one structured event; existing keys such as ``event`` keep their names."""
    if not logger.isEnabledFor(log_level):
        return
    logger.log(log_level, name, extra={"edl_event": name, "edl_fields": fields})


def clean(value: Any) -> Any:
    """Encode non-JSON values and mask sensitive keys at every depth in one pass."""
    if isinstance(value, Mapping):
        return {
            str(key): (_MASK if str(key).casefold() in SENSITIVE_KEYS else clean(item)) for key, item in value.items()
        }
    if isinstance(value, (set, frozenset)):
        return sorted((clean(item) for item in value), key=str)
    if isinstance(value, (list, tuple)):
        return [clean(item) for item in value]
    if isinstance(value, str):
        return scrub_text(value)
    if value is None or isinstance(value, (bool, int, float)):
        return value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, (Decimal, UUID, Path)):
        return str(value)
    if isinstance(value, (bytes, bytearray, memoryview)):
        return f"<{len(value)} bytes>"
    return scrub_text(str(value))


def _format_timestamp(created: float) -> str:
    return datetime.fromtimestamp(created, UTC).isoformat(timespec="microseconds").replace("+00:00", "Z")


class JsonFormatter(logging.Formatter):
    """Format one log record as one JSON object; exceptions stay inside the line."""

    def format(self, record: logging.LogRecord) -> str:
        line: dict[str, Any] = {
            "timestamp": _format_timestamp(record.created),
            "level": record.levelname,
            "logger": record.name,
        }
        event_name = getattr(record, "edl_event", None)
        if event_name is not None:
            line["event"] = str(event_name)
        else:
            line["message"] = scrub_text(record.getMessage())

        for name in CONTEXT_FIELDS:
            line[name] = clean(current_context().get(name))

        fields = getattr(record, "edl_fields", None)
        if isinstance(fields, Mapping):
            for key, value in clean(fields).items():
                key_text = str(key)
                if key_text in STRUCTURAL_FIELDS:
                    continue
                line[key_text] = value

        if record.exc_info:
            text = "".join(traceback.format_exception(*record.exc_info))
            line["exception"] = scrub_text(text).rstrip("\n")

        return json.dumps(line, default=_json_default, ensure_ascii=False, separators=(",", ":"))


def configure(level: int = logging.INFO, stream: Any = None) -> None:
    """Install the JSON handler for a job process; call only from a job's main().

    Only our own loggers (``ingestion.*`` and ``processing.*``) are set to ``level``;
    the root logger and other libraries stay at WARNING.
    """
    target = sys.stderr if stream is None else stream
    handler = logging.StreamHandler(target)
    handler.setFormatter(JsonFormatter())
    handler._edl_json = True  # type: ignore[attr-defined]

    root = logging.getLogger()
    for existing in list(root.handlers):
        if getattr(existing, "_edl_json", False):
            root.removeHandler(existing)
    root.addHandler(handler)
    root.setLevel(logging.WARNING)
    for name in OUR_LOGGERS:
        logging.getLogger(name).setLevel(level)


__all__: Sequence[str] = (
    "CONTEXT_FIELDS",
    "JsonFormatter",
    "bind",
    "clean",
    "configure",
    "current_context",
    "event",
    "scrub_text",
)
