"""Read one extraction window from a source system (spec §5.1 step 5).

Every reader connects with the source's read-only ``*_extract`` role (§13), streams rows in
chunks, and returns them in a fixed order (watermark, then primary key), so a re-run of the
same window yields the same rows in the same files.

``now()`` reads the *source's* clock, not the host's: the window end is compared with
``updated_at`` values the source wrote with its own clock, so host clock skew can neither
skip rows nor double-count beyond the overlap.
"""

from __future__ import annotations

import json
import os
import time
from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

import httpx
import psycopg
from bson import Decimal128, ObjectId, json_util
from dotenv import load_dotenv
from psycopg import sql
from psycopg.rows import dict_row
from pymongo import ASCENDING, MongoClient

from ingestion import drift
from ingestion.contracts import RAW_DOCUMENT_COLUMN, Contract

REPO_ROOT = Path(__file__).resolve().parents[1]
# 127.0.0.1, not localhost: on Windows localhost tries IPv6 first (+~2 s per connection).
DEFAULT_HOST = "127.0.0.1"
# Relaxed Extended JSON keeps BSON types that plain JSON would lose ($date, $numberDecimal,
# $oid) and stays readable. Key order is the document's own order.
RAW_JSON_OPTIONS = json_util.RELAXED_JSON_OPTIONS


class ConfigError(RuntimeError):
    """A required setting is missing; the message says which one."""


@dataclass(frozen=True)
class Window:
    """``[start, end)``: start inclusive, end exclusive (§5.1 step 2)."""

    start: datetime
    end: datetime


class Source(Protocol):
    def now(self) -> datetime: ...

    def read(self, window: Window, chunk_size: int) -> Iterator[list[dict[str, Any]]]: ...


@runtime_checkable
class Resumable(Protocol):
    """A source that pages, and can carry on from the page it last wrote (§5.1).

    The extractor sets the last written cursor before reading again after a failure, so a
    retried attempt continues instead of re-reading pages it already staged.
    """

    on_cursor: Callable[[str], None] | None

    def resume(self, cursor: str | None) -> None: ...


def load_env() -> None:
    load_dotenv(REPO_ROOT / ".env", override=False)


def _require(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise ConfigError(f"{name} is not set (copy .env.example to .env and fill it in)")
    return value


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


# ------------------------------------------------------------------ PostgreSQL


@dataclass(frozen=True)
class PostgresSettings:
    env: str  # .env prefix: CRM, POLICY, PAYMENT
    role_prefix: str  # crm, policy, payment
    dbname: str
    default_port: int


POSTGRES_SOURCES = {
    "crm": PostgresSettings("CRM", "crm", "crm_db", 5433),
    "policy": PostgresSettings("POLICY", "policy", "policy_db", 5434),
    "payment": PostgresSettings("PAYMENT", "payment", "payment_db", 5435),
}


class PostgresSource:
    def __init__(self, contract: Contract, settings: PostgresSettings) -> None:
        self.contract = contract
        self.settings = settings
        # Optional contract columns the source has dropped (ingestion.drift): read as NULL.
        self.null_columns: frozenset[str] = frozenset()

    def connect(self, *, autocommit: bool = False) -> psycopg.Connection:
        s = self.settings
        return psycopg.connect(
            host=os.environ.get(f"{s.env}_DB_HOST", DEFAULT_HOST),
            port=int(os.environ.get(f"{s.env}_DB_HOST_PORT", s.default_port)),
            dbname=s.dbname,
            user=f"{s.role_prefix}_extract",
            password=_require(f"{s.env}_DB_EXTRACT_PASSWORD"),
            autocommit=autocommit,
            connect_timeout=5,
            application_name="edl-bronze-extractor",
        )

    def now(self) -> datetime:
        with self.connect(autocommit=True) as conn:
            return _utc(conn.execute("SELECT clock_timestamp()").fetchone()[0])

    def source_columns(self) -> list[drift.SourceColumn]:
        """The live columns of the source table, for the drift check before each batch (§11)."""
        with self.connect(autocommit=True) as conn:
            rows = conn.execute(
                "SELECT column_name, data_type, is_nullable = 'YES', numeric_precision, numeric_scale "
                "FROM information_schema.columns WHERE table_schema = 'public' AND table_name = %s "
                "ORDER BY ordinal_position",
                (self.contract.source_entity,),
            ).fetchall()
        return [drift.SourceColumn(*row) for row in rows]

    def query(self) -> sql.Composed:
        c = self.contract

        def column(name: str) -> sql.Composable:
            if name in self.null_columns:
                return sql.SQL("NULL AS {}").format(sql.Identifier(name))
            return sql.Identifier(name)

        return sql.SQL("SELECT {columns} FROM {table} WHERE {wm} >= %s AND {wm} < %s ORDER BY {wm}, {pk}").format(
            columns=sql.SQL(", ").join(column(name) for name in c.column_names),
            table=sql.Identifier(c.source_entity),
            wm=sql.Identifier(c.watermark),
            pk=sql.SQL(", ").join(sql.Identifier(name) for name in c.primary_key),
        )

    def read(self, window: Window, chunk_size: int) -> Iterator[list[dict[str, Any]]]:
        # A named (server-side) cursor streams the result instead of loading it into memory.
        # It needs a transaction; the role is read-only, so the transaction is too.
        with self.connect() as conn, conn.cursor(name="edl_bronze_extract", row_factory=dict_row) as cursor:
            cursor.itersize = chunk_size
            cursor.execute(self.query(), (window.start, window.end))
            while rows := cursor.fetchmany(chunk_size):
                yield rows


# ------------------------------------------------------------------ MongoDB


class MongoSource:
    """Lands the promoted keys plus the whole document as ``_raw_document`` (§5.1)."""

    DATABASE = "claims_db"

    def __init__(self, contract: Contract) -> None:
        if not contract.is_document:
            raise ValueError(f"{contract.name} has no promoted keys; a document source needs them")
        self.contract = contract
        self._client: MongoClient | None = None

    @property
    def client(self) -> MongoClient:
        if self._client is None:
            self._client = MongoClient(
                host=os.environ.get("CLAIMS_DB_HOST", DEFAULT_HOST),
                port=int(os.environ.get("CLAIMS_DB_HOST_PORT", 27017)),
                username="claims_extract",
                password=_require("CLAIMS_DB_EXTRACT_PASSWORD"),
                authSource=self.DATABASE,
                directConnection=True,
                tz_aware=True,
                serverSelectionTimeoutMS=5000,
                appname="edl-bronze-extractor",
            )
        return self._client

    def close(self) -> None:
        if self._client is not None:
            self._client.close()
            self._client = None

    def now(self) -> datetime:
        return _utc(self.client[self.DATABASE].command("hello")["localTime"])

    def read(self, window: Window, chunk_size: int) -> Iterator[list[dict[str, Any]]]:
        c = self.contract
        cursor = (
            self.client[self.DATABASE][c.source_entity]
            .find({c.watermark: {"$gte": window.start, "$lt": window.end}})
            .sort([(c.watermark, ASCENDING), *[(key, ASCENDING) for key in c.primary_key]])
            .batch_size(chunk_size)
        )
        try:
            chunk: list[dict[str, Any]] = []
            for document in cursor:
                chunk.append(self.row(document))
                if len(chunk) == chunk_size:
                    yield chunk
                    chunk = []
            if chunk:
                yield chunk
        finally:
            cursor.close()

    def row(self, document: dict[str, Any]) -> dict[str, Any]:
        row = {column.name: _bronze_value(document.get(column.name)) for column in self.contract.bronze_columns}
        row[RAW_DOCUMENT_COLUMN] = json_util.dumps(document, json_options=RAW_JSON_OPTIONS)
        return row


def _bronze_value(value: Any) -> Any:
    """A promoted BSON value as the Python value its Bronze column expects."""
    if isinstance(value, ObjectId):
        return str(value)
    if isinstance(value, Decimal128):
        return Decimal(str(value.to_decimal()))
    if isinstance(value, datetime):
        return _utc(value)
    return value


# ------------------------------------------------------------------ Claims API


@dataclass
class ClaimsApiSource:
    """Reads claims through the Claims extraction API instead of MongoDB (§5.1, ADR-021).

    Pages are keyset pages of 500 by default; the source follows ``nextCursor`` until the API
    has no more or an item reaches ``window.end`` (items are ordered by ``updated_at``, so the
    first one at the end means the rest is in the next window).

    - ``429``: waits for ``Retry-After`` and asks again. It is not a failure, so a busy service
      never costs the batch an attempt.
    - ``5xx``, timeouts and connection errors: exponential backoff, up to five attempts per
      page; then the batch fails and the extractor's retry policy takes over.
    - It also keeps itself below the published rate, so a healthy service is not throttled.

    Each item is stored exactly as the direct MongoDB read would store it: the API returns
    relaxed Extended JSON, which this class decodes and re-encodes with the same options, so
    ``_raw_document`` of the two paths is byte-identical.
    """

    contract: Contract
    base_url: str
    api_key: str
    page_size: int = 500
    min_interval_s: float = 0.11  # just under the API's 10 requests/s
    max_page_attempts: int = 5
    timeout_s: float = 60.0
    client: httpx.Client | None = None
    sleep: Callable[[float], None] = time.sleep
    monotonic: Callable[[], float] = time.monotonic
    on_cursor: Callable[[str], None] | None = None
    _cursor: str | None = field(init=False, default=None)
    _last_request: float = field(init=False, default=0.0)
    _clock_from_api: datetime | None = field(init=False, default=None)
    # Retry counts of the last extractor run, pushed as last-run metrics (spec §12.1).
    retry_counts: dict[str, int] = field(
        init=False, default_factory=lambda: {"429": 0, "5xx": 0, "timeout": 0, "connection": 0}
    )

    def __post_init__(self) -> None:
        if not self.contract.is_document:
            raise ValueError(f"{self.contract.name} has no promoted keys; the API returns whole documents")

    @classmethod
    def from_env(cls, contract: Contract, **overrides: Any) -> ClaimsApiSource:
        load_env()
        url = os.environ.get("CLAIMS_API_URL", "").strip() or "http://127.0.0.1:8084"
        return cls(contract, url.rstrip("/"), _require("EXTRACTOR_API_KEY"), **overrides)

    def resume(self, cursor: str | None) -> None:
        self._cursor = cursor

    def _http(self) -> httpx.Client:
        if self.client is None:
            self.client = httpx.Client(
                base_url=self.base_url,
                headers={"Authorization": f"ApiKey {self.api_key}"},
                timeout=self.timeout_s,
            )
        return self.client

    def close(self) -> None:
        if self.client is not None:
            self.client.close()
            self.client = None

    def now(self) -> datetime:
        """The API's own clock, from the ``asOf`` of a one-item page (the source's clock, §5.1)."""
        page = self._get_page(updated_since=None, limit=1, cursor=None)
        self._clock_from_api = page["asOf"]
        return self._clock_from_api

    def read(self, window: Window, chunk_size: int) -> Iterator[list[dict[str, Any]]]:
        cursor = self._cursor
        while True:
            page = self._get_page(window.start, min(chunk_size, self.page_size), cursor)
            rows, reached_end = self._trim(page["items"], window.end)
            if rows:
                yield rows
            if reached_end or page["nextCursor"] is None:
                return
            # Saved only after the chunk is yielded, i.e. after it is staged: a crash then
            # repeats at most the page that was lost, never skips one.
            cursor = page["nextCursor"]
            if self.on_cursor is not None:
                self.on_cursor(cursor)

    def row(self, item: dict[str, Any]) -> dict[str, Any]:
        """The Bronze row of one API item: promoted keys plus ``_raw_document`` (§5.1)."""
        document = json_util.loads(json.dumps(item))
        row = {column.name: _bronze_value(document.get(column.name)) for column in self.contract.bronze_columns}
        row[RAW_DOCUMENT_COLUMN] = json_util.dumps(document, json_options=RAW_JSON_OPTIONS)
        return row

    def _trim(self, items: list[dict[str, Any]], until: datetime) -> tuple[list[dict[str, Any]], bool]:
        rows: list[dict[str, Any]] = []
        for item in items:
            if self._updated_at(item) >= until:
                return rows, True
            rows.append(self.row(item))
        return rows, False

    @staticmethod
    def _updated_at(item: dict[str, Any]) -> datetime:
        raw = item.get("updated_at")
        value = raw["$date"] if isinstance(raw, dict) else raw
        text = str(value)
        if text.endswith("Z"):
            text = text[:-1] + "+00:00"
        # BSON dates come back with milliseconds; fromisoformat takes 3 or 6 digits.
        return _utc(datetime.fromisoformat(text))

    def _get_page(self, updated_since: datetime | None, limit: int, cursor: str | None) -> dict[str, Any]:
        params: dict[str, Any] = {"limit": limit}
        if updated_since is not None:
            params["updatedSince"] = updated_since.astimezone(UTC).isoformat().replace("+00:00", "Z")
        if cursor is not None:
            params["cursor"] = cursor
        page = self._request(params)
        return {
            "items": page.get("items") or [],
            "nextCursor": page.get("nextCursor"),
            "asOf": self._updated_at({"updated_at": page["asOf"]}),
        }

    def _request(self, params: dict[str, Any]) -> dict[str, Any]:
        failures = 0
        while failures < self.max_page_attempts:
            self._pace()
            try:
                response = self._http().get("/v1/claims", params=params)
            except httpx.TimeoutException:  # connection refused, timeout, reset
                self.retry_counts["timeout"] += 1
                failures += 1
                if failures == self.max_page_attempts:
                    raise
                self.sleep(min(30.0, 2.0 ** (failures - 1)))
                continue
            except httpx.TransportError:
                self.retry_counts["connection"] += 1
                failures += 1
                if failures == self.max_page_attempts:
                    raise
                self.sleep(min(30.0, 2.0 ** (failures - 1)))
                continue
            if response.status_code == 429:
                self.retry_counts["429"] += 1
                self.sleep(_retry_after(response, default=1.0))
                continue
            if response.status_code >= 500:
                self.retry_counts["5xx"] += 1
                failures += 1
                if failures == self.max_page_attempts:
                    raise RuntimeError(
                        f"Claims API returned {response.status_code} for {params}: {response.text[:500]}"
                    )
                self.sleep(min(30.0, 2.0 ** (failures - 1)))
                continue
            if response.status_code != 200:
                raise RuntimeError(f"Claims API returned {response.status_code} for {params}: {response.text[:500]}")
            return response.json()
        raise RuntimeError(f"Claims API did not answer after {self.max_page_attempts} attempts: {params}")

    def _pace(self) -> None:
        """Keep under the API's rate limit instead of spending it on 429s."""
        wait = self.min_interval_s - (self.monotonic() - self._last_request)
        if self._last_request and wait > 0:
            self.sleep(wait)
        self._last_request = self.monotonic()


def _retry_after(response: httpx.Response, *, default: float) -> float:
    value = response.headers.get("Retry-After")
    if not value:
        return default
    try:
        return max(float(value), 0.1)
    except ValueError:
        return default


def for_contract(
    contract: Contract, *, claims_source: str | None = None
) -> PostgresSource | MongoSource | ClaimsApiSource:
    if contract.is_document:
        # §5.1: from M2 the platform reads claims through the API. CLAIMS_SOURCE=mongo keeps
        # the M1 path for comparisons and the NiFi POC.
        chosen = (claims_source or os.environ.get("CLAIMS_SOURCE", "api")).strip().lower()
        if chosen == "mongo":
            return MongoSource(contract)
        return ClaimsApiSource.from_env(contract)
    settings = POSTGRES_SOURCES.get(contract.source_system)
    if settings is None:
        raise ConfigError(f"no source connection for {contract.source_system!r} ({contract.name})")
    return PostgresSource(contract, settings)
