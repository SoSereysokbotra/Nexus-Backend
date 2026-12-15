"""Reading claims through the Claims extraction API (spec §5.1, ADR-021)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest
from bson import json_util

from ingestion import contracts, sources
from ingestion.contracts import RAW_DOCUMENT_COLUMN
from ingestion.sources import RAW_JSON_OPTIONS, ClaimsApiSource, Window

WINDOW = Window(datetime(2026, 12, 13, 0, 0, tzinfo=UTC), datetime(2026, 12, 13, 1, 0, tzinfo=UTC))


def claim(claim_id: str, at: str, amount: str = "4200.00") -> dict[str, Any]:
    """One item as the API returns it: relaxed Extended JSON of the stored document."""
    return {
        "_id": {"$oid": "6a2b1f2c9d3e4f5a6b7c8d9e"},
        "claim_id": claim_id,
        "customer_id": 501,
        "policy_id": 9012,
        "claim_type": "COLLISION",
        "incident_date": "2026-11-28",
        "filed_at": {"$date": at},
        "claim_amount": {"$numberDecimal": amount},
        "approved_amount": None,
        "status": "UNDER_REVIEW",
        "status_history": [{"status": "SUBMITTED", "at": {"$date": at}}],
        "updated_at": {"$date": at},
    }


def page(items: list[dict[str, Any]], next_cursor: str | None = None, as_of: str = "2026-12-13T01:00:00Z") -> dict:
    return {"items": items, "nextCursor": next_cursor, "asOf": as_of}


def source(handler, **overrides: Any) -> ClaimsApiSource:
    """A source over a mocked API; the clock is moved by hand, so sleeps cost nothing."""
    contract = contracts.load("claims.claims")
    client = httpx.Client(base_url="http://claims", transport=httpx.MockTransport(handler))
    options: dict[str, Any] = {
        "client": client,
        "sleep": lambda seconds: None,
        "monotonic": lambda: 0.0,
    } | overrides
    return ClaimsApiSource(contract, "http://claims", "test-key", **options)


def rows(source: ClaimsApiSource, **kwargs: Any) -> list[dict[str, Any]]:
    return [row for chunk in source.read(WINDOW, kwargs.get("chunk_size", 500)) for row in chunk]


def test_reads_pages_until_the_window_end() -> None:
    requested: list[dict[str, Any]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requested.append(dict(request.url.params))
        if "cursor" not in request.url.params:
            return httpx.Response(200, json=page([claim("CLM-1", "2026-12-13T00:10:00Z")], next_cursor="c1"))
        if request.url.params["cursor"] == "c1":
            return httpx.Response(
                200,
                json=page(
                    [claim("CLM-2", "2026-12-13T00:20:00Z"), claim("CLM-3", "2026-12-13T01:00:00Z")],
                    next_cursor="c2",
                ),
            )
        raise AssertionError("the source read past the window end")

    api = source(handler)
    read = rows(api)

    assert [row["claim_id"] for row in read] == ["CLM-1", "CLM-2"]
    # The item at window.end is the next window's: 01:00 belongs to [01:00, ...), not this one.
    assert requested[0]["updatedSince"] == "2026-12-13T00:00:00Z"
    assert requested[0]["limit"] == "500"
    assert requested[1]["cursor"] == "c1"
    assert len(requested) == 2


def test_stores_the_document_exactly_as_the_direct_read_would() -> None:
    item = claim("CLM-9", "2026-12-13T00:30:00Z")
    api = source(lambda request: httpx.Response(200, json=page([item])))
    (read,) = rows(api)

    # The M1 path (MongoSource) dumps the same document with these options; the API path must
    # produce the same bytes, so a checksum over the two paths can be compared.
    direct = json_util.dumps(json_util.loads(json.dumps(item)), json_options=RAW_JSON_OPTIONS)
    assert read[RAW_DOCUMENT_COLUMN] == direct
    assert read["claim_id"] == "CLM-9"
    assert read["updated_at"] == datetime(2026, 12, 13, 0, 30, tzinfo=UTC)
    assert str(read["_id"]) == "6a2b1f2c9d3e4f5a6b7c8d9e"


def test_a_429_waits_for_retry_after_and_is_not_a_failure() -> None:
    calls = {"n": 0}
    waits: list[float] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] == 1:
            return httpx.Response(429, headers={"Retry-After": "2"}, json={"title": "Too many requests"})
        return httpx.Response(200, json=page([claim("CLM-1", "2026-12-13T00:10:00Z")]))

    api = source(handler, sleep=waits.append)
    assert [row["claim_id"] for row in rows(api)] == ["CLM-1"]
    assert 2.0 in waits


def test_many_429s_never_exhaust_the_page_attempt_budget() -> None:
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] <= 6:
            return httpx.Response(429, headers={"Retry-After": "0.1"}, json={"title": "Too many requests"})
        if calls["n"] <= 8:
            return httpx.Response(503, json={"title": "unavailable"})
        return httpx.Response(200, json=page([claim("CLM-1", "2026-12-13T00:10:00Z")]))

    api = source(handler)
    assert [row["claim_id"] for row in rows(api)] == ["CLM-1"]
    assert calls["n"] == 9


def test_a_5xx_page_fails_after_five_attempts() -> None:
    calls = {"n": 0}

    def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        return httpx.Response(503, json={"title": "unavailable"})

    with pytest.raises(RuntimeError, match="503"):
        rows(source(handler))
    assert calls["n"] == 5


def test_the_cursor_is_saved_after_each_page_and_resumes_after_it() -> None:
    saved: list[str] = []
    requested: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        cursor = request.url.params.get("cursor")
        requested.append(cursor or "")
        if cursor is None:
            return httpx.Response(200, json=page([claim("CLM-1", "2026-12-13T00:10:00Z")], next_cursor="c1"))
        return httpx.Response(200, json=page([claim("CLM-2", "2026-12-13T00:20:00Z")]))

    api = source(handler)
    api.on_cursor = saved.append
    assert [row["claim_id"] for row in rows(api)] == ["CLM-1", "CLM-2"]
    assert saved == ["c1"]

    # A second attempt resumes after the saved cursor: page one is not read again.
    later: list[str] = []

    def resumed(request: httpx.Request) -> httpx.Response:
        later.append(request.url.params.get("cursor") or "")
        return httpx.Response(200, json=page([claim("CLM-2", "2026-12-13T00:20:00Z")]))

    retry = source(resumed)
    retry.resume("c1")
    assert [row["claim_id"] for row in rows(retry)] == ["CLM-2"]
    assert later == ["c1"]


def test_the_clock_comes_from_the_api() -> None:
    api = source(lambda request: httpx.Response(200, json=page([], as_of="2026-12-13T00:59:59.500Z")))
    assert api.now() == datetime(2026, 12, 13, 0, 59, 59, 500000, tzinfo=UTC)


def test_claims_read_the_api_by_default_and_mongo_on_request(monkeypatch) -> None:
    monkeypatch.setenv("EXTRACTOR_API_KEY", "test-key")
    monkeypatch.delenv("CLAIMS_SOURCE", raising=False)
    contract = contracts.load("claims.claims")

    assert isinstance(sources.for_contract(contract), ClaimsApiSource)
    assert isinstance(sources.for_contract(contract, claims_source="mongo"), sources.MongoSource)
    assert isinstance(sources.for_contract(contracts.load("crm.customers")), sources.PostgresSource)


def test_the_window_of_a_page_is_not_widened_by_a_late_item() -> None:
    """An item updated exactly at window.start is in the window; the API's updatedSince is inclusive."""
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request.url.params["updatedSince"])
        return httpx.Response(200, json=page([claim("CLM-1", "2026-12-13T00:00:00Z")]))

    assert [row["claim_id"] for row in rows(source(handler))] == ["CLM-1"]
    assert seen == ["2026-12-13T00:00:00Z"]
    assert WINDOW.end - WINDOW.start == timedelta(hours=1)
