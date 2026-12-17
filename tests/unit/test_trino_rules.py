"""infrastructure/trino/rules.json: the Data API's Trino users see what spec §7.6 allows, no more."""

from __future__ import annotations

import json
from pathlib import Path

from ingestion import contracts
from processing.common import tables

RULES = json.loads((Path(__file__).resolve().parents[2] / "infrastructure" / "trino" / "rules.json").read_text())
# The only columns of silver.customers the audited support query may read (§7.6).
PII_COLUMNS = {"customer_id", "email"}


def table_rule(user: str, schema: str, table: str) -> dict:
    """The first matching rule, as Trino applies them."""
    import re

    for rule in RULES["tables"]:
        if all(
            re.fullmatch(rule[key], value)
            for key, value in (("user", user), ("schema", schema), ("table", table))
            if key in rule
        ):
            return rule
    raise AssertionError(f"no rule for {user} on {schema}.{table}")


def denied(rule: dict) -> set[str]:
    return {column["name"] for column in rule.get("columns", []) if column.get("allow") is False}


def test_the_pii_user_reads_only_the_customer_id_and_email():
    rule = table_rule("data-api-pii", "silver", "customers")
    assert rule["privileges"] == ["SELECT"]
    every_column = set(tables.table_columns(contracts.load("crm.customers")))
    assert every_column - denied(rule) == PII_COLUMNS, "a new silver.customers column must be denied to data-api-pii"


def test_the_pii_user_reads_no_other_table():
    assert table_rule("data-api-pii", "silver", "policies")["privileges"] == []
    assert table_rule("data-api-pii", "gold", "customer_360")["privileges"] == []


def test_the_data_api_reads_gold_but_not_silver_records():
    assert table_rule("data-api", "gold", "customer_360")["privileges"] == ["SELECT"]
    assert table_rule("data-api", "silver", "customers")["privileges"] == []
    quarantine = table_rule("data-api", "silver", "quarantine_customers")
    assert {"record", "failure_reasons"} <= denied(quarantine), "quarantined records hold personal data"


def test_other_users_keep_their_access():
    assert "SELECT" in table_rule("edl-reconcile", "silver", "customers")["privileges"]
