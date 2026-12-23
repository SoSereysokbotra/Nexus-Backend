"""processing.common.dq.engine: the DQ rules run against a DataFrame (spec §8.1, §8.3, §8.5).

Uses a local SparkSession (``conftest.py``); skipped without PySpark. The reference tables of
``exists_in`` are Iceberg tables in production; here a small stand-in session serves them from
memory, because the unit session has no catalog.
"""

from __future__ import annotations

from types import SimpleNamespace

import pytest

# Before the engine, which imports PySpark itself: without this line pytest stops at collection.
pytest.importorskip("pyspark", reason="PySpark is in the optional spark group: uv sync --group spark")

from processing.common.dq import engine
from processing.common.dq.rules import Rule


def rule(rule_id: str, check: str, severity: str = "error", **fields) -> Rule:
    columns = fields.pop("columns", ())
    return Rule(
        id=rule_id,
        entity="customers",
        check=check,
        severity=severity,
        description=f"{rule_id} description",
        columns=tuple(columns),
        **fields,
    )


NOT_NULL = rule("CUS-001", "not_null", columns=["customer_id"])
EMAIL = rule("CUS-002", "regex", columns=["email"], pattern=r"^[^@\s]+@[^@\s]+$", allow_null=True)
CODE = rule("CUS-006", "regex", columns=["country_code"], pattern=r"^[A-Z]{2}$")
ADULT = rule("CUS-003", "expr", expression="age >= 18")
SHORT_NAME = rule("CUS-007", "expr", severity="warn", expression="length(name) <= 5")
UNIQUE_EMAIL = rule("CUS-004", "unique", severity="warn", columns=["email"], where="NOT deleted")
KNOWN_COUNTRY = rule(
    "CUS-005", "exists_in", severity="warn", columns=["country_code"], table="silver.country_region", key="code"
)

SCHEMA = "customer_id int, email string, country_code string, age int, name string, deleted boolean"
ROWS = [
    (1, "a@x.io", "KH", 30, "Ann", False),  # clean
    (None, "b@x.io", "KH", 40, "Bo", False),  # CUS-001
    (3, "not-an-email", "TH", 17, "Chan", False),  # CUS-002 and CUS-003
    (4, None, "kh", 25, "Dara Long", False),  # CUS-006 (lower case), warn CUS-007; a null email passes
    (5, "a@x.io", None, None, "Em", True),  # CUS-006 (null), CUS-003 (null age is not >= 18)
]


@pytest.fixture(scope="module")
def customers(spark):
    return spark.createDataFrame(ROWS, SCHEMA)


def by_id(frame) -> dict:
    return {row["name"]: row for row in frame.collect()}


def test_rows_failing_an_error_rule_are_rejected_with_every_failed_rule_and_reason(customers):
    checked = by_id(engine.with_checks(customers, [NOT_NULL, EMAIL, CODE, ADULT, SHORT_NAME]))

    assert checked["Ann"][engine.ERROR_OK] is True
    assert checked["Ann"][engine.FAILED] == []
    assert checked["Bo"][engine.FAILED] == ["CUS-001"]
    assert checked["Chan"][engine.FAILED] == ["CUS-002", "CUS-003"]
    assert checked["Chan"][engine.REASONS] == ["CUS-002: CUS-002 description", "CUS-003: CUS-003 description"]
    assert checked["Dara Long"][engine.FAILED] == ["CUS-006", "CUS-007"]  # a null email passes CUS-002
    assert checked["Em"][engine.FAILED] == ["CUS-006", "CUS-003"]
    assert {name: row[engine.ERROR_OK] for name, row in checked.items()} == {
        "Ann": True,
        "Bo": False,
        "Chan": False,
        "Dara Long": False,
        "Em": False,
    }


def test_a_warn_rule_is_reported_but_does_not_reject(customers):
    checked = by_id(engine.with_checks(customers, [SHORT_NAME]))

    assert checked["Dara Long"][engine.FAILED] == ["CUS-007"]
    assert checked["Dara Long"][engine.ERROR_OK] is True


def test_failed_rules_keep_the_rule_order(customers):
    checked = by_id(engine.with_checks(customers, [ADULT, EMAIL]))

    assert checked["Chan"][engine.FAILED] == ["CUS-003", "CUS-002"]


def test_a_null_passes_a_regex_only_with_allow_null(spark):
    frame = spark.createDataFrame([(None,)], "email string")
    strict = rule("CUS-008", "regex", columns=["email"], pattern="@")

    assert engine.with_checks(frame, [EMAIL]).first()[engine.ERROR_OK] is True
    assert engine.with_checks(frame, [strict]).first()[engine.ERROR_OK] is False


def test_not_null_needs_every_column(spark):
    frame = spark.createDataFrame([(1, None), (1, 2)], "a int, b int")
    both = rule("POL-001", "not_null", columns=["a", "b"])

    assert [row[engine.ERROR_OK] for row in engine.with_checks(frame, [both]).orderBy("b").collect()] == [False, True]


def test_without_row_level_rules_every_row_passes_with_empty_arrays(customers):
    checked = engine.with_checks(customers, [UNIQUE_EMAIL, KNOWN_COUNTRY]).collect()

    assert all(row[engine.ERROR_OK] for row in checked)
    assert all(row[engine.FAILED] == [] and row[engine.REASONS] == [] for row in checked)


def test_a_counted_check_has_no_row_expression(customers):
    with pytest.raises(ValueError, match="CUS-004: check 'unique' is not evaluated per row"):
        engine.expression(customers, UNIQUE_EMAIL)


def test_rule_counts_give_passed_and_failed_per_row_level_rule(customers):
    checked = engine.with_checks(customers, [NOT_NULL, ADULT, UNIQUE_EMAIL])

    assert engine.rule_counts(checked, [NOT_NULL, ADULT, UNIQUE_EMAIL]) == [("CUS-001", 4, 1), ("CUS-003", 3, 2)]
    assert engine.rule_counts(checked, [UNIQUE_EMAIL]) == []


def test_rule_counts_of_an_empty_batch_are_zero(spark):
    empty = engine.with_checks(spark.createDataFrame([], "customer_id int"), [NOT_NULL])

    assert engine.rule_counts(empty, [NOT_NULL]) == [("CUS-001", 0, 0)]


def test_unique_counts_rows_sharing_a_key_inside_the_where_scope(spark):
    frame = spark.createDataFrame(
        [("a@x.io", False), ("a@x.io", False), ("a@x.io", True), ("b@x.io", False), (None, False), (None, False)],
        "email string, deleted boolean",
    )

    assert engine.unique_counts(frame, [UNIQUE_EMAIL, NOT_NULL]) == [("CUS-004", 2)]
    everywhere = rule("CUS-009", "unique", severity="warn", columns=["email"])
    assert engine.unique_counts(frame, [everywhere]) == [("CUS-009", 3)]


def reference_session(spark, tables: dict):
    """A stand-in for the job's session: ``tables`` name -> DataFrame, read as Iceberg tables."""
    return SimpleNamespace(
        catalog=SimpleNamespace(tableExists=lambda name: name in tables),
        read=SimpleNamespace(format=lambda fmt: SimpleNamespace(load=lambda name: tables[name])),
        table=lambda name: tables[name],
    )


@pytest.fixture(scope="module")
def regions(spark):
    return spark.createDataFrame([("KH",), ("TH",)], "code string")


def test_reference_counts_rows_whose_value_is_missing_from_the_reference(spark, customers, regions):
    session = reference_session(spark, {"silver.country_region": regions})

    # "kh" is not "KH" and a null is no value: one missing row (Dara Long's "kh").
    assert engine.reference_counts(customers, [KNOWN_COUNTRY, NOT_NULL], session) == [("CUS-005", 1)]
    live_only = rule(
        "CUS-010",
        "exists_in",
        severity="warn",
        columns=["country_code"],
        table="silver.country_region",
        key="code",
        where="age > 26",
    )
    assert engine.reference_counts(customers, [live_only], session) == [("CUS-010", 0)]


def test_reference_counts_refuse_without_a_session_or_a_reference_table(spark, customers):
    with pytest.raises(ValueError, match="needs a SparkSession"):
        engine.reference_counts(customers, [KNOWN_COUNTRY], None)
    with pytest.raises(ValueError, match="does not exist yet"):
        engine.reference_counts(customers, [KNOWN_COUNTRY], reference_session(spark, {}))


def test_the_orphan_flag_marks_rows_whose_reference_is_missing(spark, customers, regions):
    session = reference_session(spark, {"silver.country_region": regions})
    flagged = {
        row["name"]: row[engine.ORPHAN_COL]
        for row in engine.with_orphan_flag(customers, [KNOWN_COUNTRY], session).collect()
    }

    assert flagged == {"Ann": False, "Bo": False, "Chan": False, "Dara Long": True, "Em": False}


def test_without_the_reference_table_every_row_with_a_value_is_an_orphan(spark, customers):
    for session in (None, reference_session(spark, {})):
        flagged = {
            row["name"]: row[engine.ORPHAN_COL]
            for row in engine.with_orphan_flag(customers, [KNOWN_COUNTRY], session).collect()
        }
        assert flagged == {"Ann": True, "Bo": True, "Chan": True, "Dara Long": True, "Em": False}


def test_without_reference_rules_the_frame_is_unchanged(customers):
    assert engine.with_orphan_flag(customers, [NOT_NULL], None) is customers


def test_rejection_rate_and_total_rows(customers):
    assert engine.total_rows(customers) == 5
    assert engine.rejection_rate(1, 4) == 0.25
    assert engine.rejection_rate(0, 0) == 0.0


def test_open_quarantine_rows_are_counted_and_a_missing_table_is_zero(spark):
    quarantine = spark.createDataFrame([("OPEN",), ("OPEN",), ("FIXED_AT_SOURCE",)], "resolution_status string")
    session = reference_session(spark, {"silver.quarantine_customers": quarantine})

    assert engine.quarantine_open_count(session, "silver.quarantine_customers") == 2
    assert engine.quarantine_open_count(session, "silver.quarantine_policies") == 0
