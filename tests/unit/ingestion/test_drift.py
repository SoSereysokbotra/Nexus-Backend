"""Unit tests for the source schema drift check (spec §11, M6 F8)."""

from __future__ import annotations

import pytest
from test_extract import ROWS, T0, FakeMetadata, extractor

from ingestion import contracts, drift, extract, metrics, sources
from ingestion.sources import Window


def matching(contract: contracts.Contract) -> list[drift.SourceColumn]:
    """The source columns of a table that matches its contract exactly."""
    columns = []
    for column in contract.columns:
        data_type = sorted(drift.PG_TYPES[column.type])[0]
        columns.append(drift.SourceColumn(column.name, data_type, column.nullable, column.precision, column.scale))
    return columns


def replaced(columns: list[drift.SourceColumn], name: str, **changes) -> list[drift.SourceColumn]:
    out = []
    for column in columns:
        if column.name == name:
            values = {**column.__dict__, **changes}
            column = drift.SourceColumn(**values)
        out.append(column)
    return out


@pytest.fixture
def customers():
    return contracts.load("crm.customers")


@pytest.fixture
def policies():
    return contracts.load("policy.policies")


def test_a_matching_source_has_no_drift(customers):
    report = drift.compare(customers, matching(customers))
    assert report.changes == ()
    assert report.counts() == {"added": 0, "compatible": 0, "removed": 0, "changed": 0}
    assert "matches the contract" in report.summary()


def test_varchar_char_and_text_are_all_a_string(customers):
    for data_type in ("character varying", "character", "text"):
        assert drift.compare(customers, replaced(matching(customers), "email", data_type=data_type)).changes == ()


def test_a_new_source_column_is_additive_and_does_not_stop_the_batch(customers):
    report = drift.compare(customers, [*matching(customers), drift.SourceColumn("loyalty_tier", "text")])
    assert [(c.column, c.kind, c.breaking) for c in report.changes] == [("loyalty_tier", "added", False)]
    assert report.breaking == ()


def test_a_dropped_optional_column_is_read_as_null(customers):
    columns = [column for column in matching(customers) if column.name != "phone"]
    report = drift.compare(customers, columns)
    assert [(c.column, c.kind, c.breaking) for c in report.changes] == [("phone", "removed", False)]
    assert report.null_columns == frozenset({"phone"})


@pytest.mark.parametrize("name", ["first_name", "customer_id", "updated_at"])
def test_a_dropped_required_key_or_watermark_column_stops_the_batch(customers, name):
    report = drift.compare(customers, [column for column in matching(customers) if column.name != name])
    assert [(c.column, c.kind, c.breaking) for c in report.changes] == [(name, "removed", True)]
    assert report.null_columns == frozenset()


@pytest.mark.parametrize(
    ("name", "changes", "kind", "breaking"),
    [
        ("customer_id", {"data_type": "integer"}, "compatible", False),
        ("customer_id", {"data_type": "smallint"}, "compatible", False),
        ("updated_at", {"data_type": "timestamp without time zone"}, "changed", True),
        ("registration_date", {"data_type": "text"}, "changed", True),
        ("email", {"data_type": "integer"}, "changed", True),
    ],
)
def test_type_changes_are_compatible_or_breaking(customers, name, changes, kind, breaking):
    report = drift.compare(customers, replaced(matching(customers), name, **changes))
    assert [(c.column, c.kind, c.breaking) for c in report.changes] == [(name, kind, breaking)]


def test_a_decimal_keeps_its_scale_or_breaks(policies):
    wider = drift.compare(policies, replaced(matching(policies), "premium_amount", precision=14))
    assert [(c.kind, c.breaking) for c in wider.changes] == [("compatible", False)]
    rescaled = drift.compare(policies, replaced(matching(policies), "premium_amount", precision=12, scale=4))
    assert [(c.kind, c.breaking) for c in rescaled.changes] == [("changed", True)]
    assert "scale" in rescaled.summary()


def test_document_sources_are_not_checked_here():
    with pytest.raises(ValueError, match="table sources only"):
        drift.compare(contracts.load("claims.claims"), [])


# ------------------------------------------------------------------ the extractor


class DriftedSource(sources.PostgresSource):
    """A Postgres source with given live columns and in-memory rows (no database)."""

    def __init__(self, contract, columns, rows):
        super().__init__(contract, sources.POSTGRES_SOURCES["crm"])
        self.columns = columns
        self.rows = rows
        self.reads = 0

    def source_columns(self):
        return self.columns

    def now(self):
        return T0.replace(hour=10)

    def read(self, window, chunk_size):
        self.reads += 1
        yield [dict(row, **dict.fromkeys(self.null_columns)) for row in self.rows]


@pytest.fixture
def pushed(monkeypatch):
    calls = []
    monkeypatch.setattr(metrics, "record_schema_drift", lambda **kwargs: calls.append(kwargs))
    return calls


WINDOW = Window(T0, T0.replace(hour=9))


def test_a_breaking_change_fails_the_batch_before_anything_is_written(customers, object_store, pushed):
    metadata = FakeMetadata(watermark=T0)
    columns = replaced(matching(customers), "updated_at", data_type="text")
    source = DriftedSource(customers, columns, ROWS)
    with pytest.raises(drift.SchemaDriftError, match="updated_at changed"):
        extractor(metadata, object_store).run(customers, source, window=WINDOW)
    (batch,) = metadata.batches.values()
    assert batch["status"] == "FAILED" and "SchemaDriftError" in batch["error"]
    assert metadata.watermark("crm", "customers") == T0
    assert source.reads == 0
    assert object_store.list("") == []
    counts = {**dict.fromkeys(drift.KINDS, 0), "changed": 1}
    assert pushed == [{"source": "crm", "entity": "customers", "counts": counts}]


def test_an_added_column_is_reported_and_the_batch_commits(customers, object_store, pushed):
    metadata = FakeMetadata(watermark=T0)
    source = DriftedSource(customers, [*matching(customers), drift.SourceColumn("loyalty_tier", "text")], ROWS)
    result = extractor(metadata, object_store).run(customers, source, window=WINDOW)
    assert result.status == "COMMITTED" and result.rows == len(ROWS)
    assert pushed[0]["counts"]["added"] == 1


def test_a_clean_source_pushes_zeros_so_the_alerts_clear(customers, object_store, pushed):
    result = extractor(FakeMetadata(watermark=T0), object_store).run(
        customers, DriftedSource(customers, matching(customers), ROWS), window=WINDOW
    )
    assert result.status == "COMMITTED"
    assert pushed == [{"source": "crm", "entity": "customers", "counts": dict.fromkeys(drift.KINDS, 0)}]


def test_a_dropped_optional_column_is_selected_as_null(customers, pushed):
    source = DriftedSource(customers, [c for c in matching(customers) if c.name != "phone"], ROWS)
    report = extract.check_schema(customers, source)
    assert report is not None and report.null_columns == {"phone"}
    query = source.query().as_string(None)
    assert 'NULL AS "phone"' in query
    assert '"email"' in query and 'NULL AS "email"' not in query


def test_non_postgres_sources_are_not_checked(customers, pushed):
    class NotPostgres:
        pass

    assert extract.check_schema(customers, NotPostgres()) is None
    assert pushed == []
