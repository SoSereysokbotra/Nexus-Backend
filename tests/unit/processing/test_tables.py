"""processing.common.tables: the Silver DDL and the guarded MERGE (spec §7.1), built from contracts."""

from __future__ import annotations

from ingestion import contracts
from processing.common import tables


def customers():
    return contracts.load("crm.customers")


def test_the_table_has_the_contract_columns_then_the_silver_columns():
    contract = customers()
    columns = tables.table_columns(contract)
    assert columns[: len(contract.bronze_columns)] == [column.name for column in contract.bronze_columns]
    assert columns[-5:] == ["_source_version", "_first_seen_at", "_last_updated_at", "_last_batch_id", "_is_deleted"]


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
