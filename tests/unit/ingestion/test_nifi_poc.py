"""The parts of the NiFi proof of concept that need no NiFi (spec §5.4)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest
from bson import Decimal128, ObjectId, json_util

from ingestion.nifi import claims_poc as poc
from ingestion.sources import Window

WINDOW = Window(datetime(2026, 12, 1, tzinfo=UTC), datetime(2026, 12, 16, tzinfo=UTC))
CLAIM = {
    "_id": ObjectId("65f000000000000000000001"),
    "claim_amount": Decimal128("120.50"),
    "updated_at": datetime(2026, 12, 2, 10, 30, 0, 123000, tzinfo=UTC),
}


def test_the_flow_writes_only_to_the_isolated_prefix():
    prefix = poc.run_prefix(WINDOW)
    assert prefix.startswith("bronze_poc/nifi/claims/batch_id=")
    assert poc.run_prefix(WINDOW) == prefix  # a rerun of the window lands on the same objects
    assert poc.run_prefix(Window(WINDOW.start, WINDOW.end + timedelta(hours=1))) != prefix


def test_the_query_takes_the_window_from_parameters():
    bounds = json.loads(poc.mongo_query())["updated_at"]
    assert bounds == {"$gte": {"$date": "#{window.start}"}, "$lt": {"$date": "#{window.end}"}}


def test_window_bounds_are_whole_milliseconds():
    assert poc.instant(datetime(2026, 12, 1, 8, 0, 0, 5000, tzinfo=UTC)) == "2026-12-01T08:00:00.005Z"
    with pytest.raises(ValueError, match="whole milliseconds"):
        poc.instant(datetime(2026, 12, 1, 8, 0, 0, 5001, tzinfo=UTC))


@pytest.mark.parametrize("options", [json_util.RELAXED_JSON_OPTIONS, json_util.CANONICAL_JSON_OPTIONS])
def test_documents_compare_by_content_and_not_by_json_spelling(options):
    data = json_util.dumps([CLAIM], json_options=options).encode()
    result = poc.difference(poc.documents(json_util.dumps(CLAIM).encode()), poc.documents(data))
    assert result == {"expected": 1, "actual": 1, "missing": 0, "unexpected": 0, "duplicates": 0, "different": 0}


def test_difference_counts_each_kind_of_mismatch():
    other = {**CLAIM, "_id": ObjectId("65f000000000000000000002")}
    changed = {**CLAIM, "claim_amount": Decimal128("1.00")}
    result = poc.difference([CLAIM, other], [changed, changed, {"_id": "x"}])
    assert (result["missing"], result["unexpected"], result["duplicates"], result["different"]) == (1, 1, 1, 1)


def test_property_names_are_resolved_from_the_names_on_screen():
    descriptors = {"mongo-uri": {"displayName": "Mongo URI"}}
    assert poc.named_properties(descriptors, {"Mongo URI": "x"}) == {"mongo-uri": "x"}
    with pytest.raises(poc.NifiError, match="no such property: Nope"):
        poc.named_properties(descriptors, {"Nope": "x"})


def test_a_failed_read_is_found_in_the_bulletins():
    """GetMongo drops no file when MongoDB is down, so an empty queue does not mean success."""

    class Board:
        def call(self, method, path, **params):
            bulletin = {"id": 7, "level": "ERROR", "sourceName": poc.MONGO, "message": "Timed out"}
            entries = [{"bulletin": bulletin}, {"bulletin": {**bulletin, "id": 8, "level": "WARNING"}}, {"id": 9}]
            return {"bulletinBoard": {"bulletins": entries}}

    assert poc.errors(Board(), "group") == {7: "read claims window: Timed out"}
