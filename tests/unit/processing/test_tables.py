"""processing.common.tables: the Silver DDL and the guarded MERGE (spec §7.1), built from contracts."""

from __future__ import annotations

import pytest

from ingestion import contracts
from processing.common import tables


def customers():
    return contracts.load("crm.customers")


def claims():
    return contracts.load("claims.claims")


def test_the_table_has_the_contract_columns_then_the_silver_columns():
    contract = customers()
    columns = tables.table_columns(contract)
    assert columns[: len(contract.columns)] == [column.name for column in contract.columns]
    assert columns[-5:] == ["_source_version", "_first_seen_at", "_last_updated_at", "_last_batch_id", "_is_deleted"]


def test_a_document_source_gets_every_contract_column_not_only_the_promoted_keys():
    contract = claims()
    assert len(contract.bronze_columns) == 3  # Bronze keeps the rest inside _raw_document
    columns = tables.table_columns(contract)
    assert columns[: len(contract.columns)] == list(contract.column_names)
    assert {"status_history", "adjuster", "documents"} <= set(columns)


def test_derived_columns_sit_between_the_contract_columns_and_the_silver_columns():
    columns = tables.table_columns(claims(), [("closed_at", "timestamp")])
    assert columns.index("closed_at") == len(claims().columns)
    assert columns[-5] == "_source_version"


def test_create_table_keeps_the_contract_types_and_the_location():
    sql = tables.create_table_sql(
        "lake.silver.customers", customers(), location="s3a://silver/customers", partition="months(updated_at)"
    )
    assert sql.startswith("CREATE TABLE IF NOT EXISTS lake.silver.customers (")
    assert "customer_id          bigint" in sql
    assert "_is_deleted          boolean" in sql
    assert "PARTITIONED BY (months(updated_at))" in sql
    assert "LOCATION 's3a://silver/customers'" in sql
    assert "'format-version' = '2'" in sql


def test_create_table_also_takes_a_derived_column():
    sql = tables.create_table_sql(
        "lake.silver.claims",
        claims(),
        location="s3a://silver/claims",
        partition="months(filed_at)",
        extra_columns=[("closed_at", "timestamp")],
    )
    assert "claim_amount         decimal(12,2)" in sql
    assert "status_history       string" in sql
    assert "closed_at            timestamp" in sql
    assert sql.index("closed_at") < sql.index("_source_version")
    assert "PARTITIONED BY (months(filed_at))" in sql


def test_a_derived_table_is_created_from_its_own_columns():
    sql = tables.create_columns_sql(
        "lake.silver.claim_status_events",
        [("claim_id", "string"), ("sequence", "int")],
        location="s3a://silver/claim_status_events",
    )
    assert sql.startswith("CREATE TABLE IF NOT EXISTS lake.silver.claim_status_events (")
    assert "claim_id             string" in sql
    assert "_source_version" not in sql  # the caller lists every column


def test_the_merge_only_lets_a_newer_version_replace_a_row():
    sql = tables.merge_sql(
        "t_table", "s_view", key=["customer_id"], columns=["customer_id", "email", "_source_version", "_first_seen_at"]
    )
    assert "ON t.customer_id = s.customer_id" in sql
    assert "WHEN MATCHED AND s._source_version > t._source_version THEN UPDATE SET" in sql
    update = sql.split("UPDATE SET", 1)[1].split("\n", 1)[0]
    assert "email = s.email" in update
    assert "customer_id =" not in update  # the key is never updated
    assert "_first_seen_at" not in update  # set on insert only
    assert "INSERT (customer_id, email, _source_version, _first_seen_at)" in sql


def test_a_compound_key_joins_on_every_column():
    sql = tables.merge_sql("t", "s", key=["a", "b"], columns=["a", "b", "c"])
    assert "ON t.a = s.a AND t.b = s.b" in sql


def test_quarantine_refreshes_only_open_records():
    sql = tables.quarantine_sql("lake.silver.quarantine_customers", "q")
    assert "ON t._record_id = s._record_id" in sql
    assert "WHEN MATCHED AND t.resolution_status = 'OPEN'" in sql
    assert "WHEN NOT MATCHED THEN INSERT *" in sql


def test_full_rebuild_merge_allows_same_version_update():
    sql = tables.merge_sql(
        "t_table",
        "s_view",
        key=["customer_id"],
        columns=["customer_id", "phone", "_source_version"],
        allow_same_version=True,
    )
    assert "WHEN MATCHED AND s._source_version >= t._source_version THEN UPDATE SET" in sql


def test_missing_columns_are_added_at_the_end():
    columns = (("a", "int"), ("b", "string"), ("c", "date"))
    assert tables.add_columns_sql("lake.gold.t", columns, ["a", "b", "c"]) is None
    assert tables.add_columns_sql("lake.gold.t", columns, ["a", "b"]) == "ALTER TABLE lake.gold.t ADD COLUMNS (c date)"


def test_a_new_column_in_the_middle_is_refused():
    with pytest.raises(ValueError, match="must come after"):
        tables.add_columns_sql("lake.gold.t", (("a", "int"), ("b", "string"), ("c", "date")), ["a", "c"])


def test_a_contract_type_without_a_spark_type_is_refused():
    import dataclasses

    odd = dataclasses.replace(customers().columns[0], type="geometry")
    with pytest.raises(ValueError, match="no Spark type for contract type 'geometry'"):
        tables.spark_type(odd)


def test_latest_versions_keeps_the_newest_version_and_the_first_delivered_copy(spark):
    from datetime import datetime

    frame = spark.createDataFrame(
        [
            (1, 1, "r1", datetime(2026, 12, 1), "b1", "old"),
            (1, 2, "r2", datetime(2026, 12, 2), "b2", "new, first copy"),
            (1, 2, "r2", datetime(2026, 12, 3), "b3", "new, second copy"),
            (2, 5, "r5", datetime(2026, 12, 1), "b1", "only"),
        ],
        "id int, _source_version long, _record_id string, _ingested_at timestamp, _batch_id string, note string",
    )

    kept = {row["id"]: row["note"] for row in tables.latest_versions(frame, ["id"]).collect()}

    assert kept == {1: "new, first copy", 2: "only"}
