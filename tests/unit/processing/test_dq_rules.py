"""processing.common.dq.rules: reading and validating data-quality rule files (spec §8.1)."""

from __future__ import annotations

import pytest

from processing.common.dq import rules

VALID = """
- id: CUS-001
  entity: customers
  check: not_null
  columns: [customer_id, email]
  severity: error
  description: Customer id and email are required
- id: CUS-002
  entity: customers
  check: regex
  columns: email
  pattern: '^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$'
  allow_null: true
  severity: error
  description: Email must be a valid address
- id: CUS-004
  entity: customers
  check: unique
  columns: [email]
  severity: warn
  description: Duplicate email
"""


def write(tmp_path, text: str, name: str = "customers.yaml"):
    path = tmp_path / name
    path.write_text(text, encoding="utf-8")
    return path


def test_load_reads_rules_in_file_order(tmp_path):
    loaded = rules.load(write(tmp_path, VALID))
    assert [rule.id for rule in loaded] == ["CUS-001", "CUS-002", "CUS-004"]
    assert loaded[1].columns == ("email",)
    assert loaded[1].allow_null is True
    assert loaded[1].pattern.startswith("^[^@")
    assert loaded[2].is_error is False
    assert loaded[2].is_row_level is False
    assert loaded[0].is_row_level is True


def test_load_rejects_a_bad_id(tmp_path):
    path = write(tmp_path, VALID.replace("CUS-001", "CUSTOMER-1"))
    with pytest.raises(rules.RuleError, match="invalid rule id"):
        rules.load(path)


def test_load_rejects_a_duplicate_id(tmp_path):
    path = write(tmp_path, VALID + VALID.split("- id:")[1].join(["- id:", ""]))
    with pytest.raises(rules.RuleError, match="appears twice"):
        rules.load(path)


def test_load_rejects_an_unknown_check(tmp_path):
    path = write(tmp_path, VALID.replace("check: unique", "check: magic"))
    with pytest.raises(rules.RuleError, match="'check' must be one of"):
        rules.load(path)


def test_load_rejects_a_missing_pattern(tmp_path):
    path = write(tmp_path, VALID.replace("  pattern: '^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$'\n", ""))
    with pytest.raises(rules.RuleError, match="needs 'pattern'"):
        rules.load(path)


def test_load_rejects_an_empty_file(tmp_path):
    with pytest.raises(rules.RuleError, match="non-empty list"):
        rules.load(write(tmp_path, "\n"))


def test_load_rejects_invalid_yaml(tmp_path):
    with pytest.raises(rules.RuleError, match="not valid YAML"):
        rules.load(write(tmp_path, "- id: [\n"))


def test_exists_in_needs_table_and_key(tmp_path):
    path = write(
        tmp_path,
        """
- id: CUS-005
  entity: customers
  check: exists_in
  columns: [country_code]
  table: silver.country_region
  severity: warn
  description: Country code must exist
""",
    )
    with pytest.raises(rules.RuleError, match="needs 'columns', 'table' and 'key'"):
        rules.load(path)


def test_load_all_groups_by_entity(tmp_path):
    write(tmp_path, VALID, "customers.yaml")
    write(
        tmp_path,
        """
- id: POL-001
  entity: policies
  check: not_null
  columns: [policy_id]
  severity: error
  description: Policy id is required
""",
        "policies.yaml",
    )
    loaded = rules.load_all(tmp_path)
    assert sorted(loaded) == ["customers", "policies"]
    assert [rule.id for rule in loaded["policies"]] == ["POL-001"]


def test_for_entity_accepts_a_qualified_name(tmp_path):
    write(tmp_path, VALID, "customers.yaml")
    assert len(rules.for_entity("crm.customers", tmp_path)) == 3


def test_for_entity_names_the_missing_entity(tmp_path):
    write(tmp_path, VALID, "customers.yaml")
    with pytest.raises(rules.RuleError, match="no rules for 'policies'"):
        rules.for_entity("policies", tmp_path)


def test_repository_rule_files_are_valid():
    """The real catalog in data-quality/rules/ must load, so a bad edit fails at test time."""
    catalog = rules.load_all()
    assert {"customers", "country_region"} <= set(catalog)
    for entity, entity_rules in catalog.items():
        for rule in entity_rules:
            assert rule.entity == entity
            assert rule.description


def test_where_limits_a_counted_check(tmp_path):
    text = VALID.replace(
        "  columns: [email]\n  severity: warn", "  columns: [email]\n  where: NOT _is_deleted\n  severity: warn"
    )
    loaded = rules.load(write(tmp_path, text))
    assert loaded[2].where == "NOT _is_deleted"
    assert loaded[0].where is None


def test_where_is_refused_on_a_row_level_check(tmp_path):
    text = VALID.replace("  allow_null: true\n", "  allow_null: true\n  where: NOT _is_deleted\n")
    with pytest.raises(rules.RuleError, match="unique and exists_in only"):
        rules.load(write(tmp_path, text))


def test_exists_in_is_a_counted_check(tmp_path):
    text = (
        VALID
        + """- id: CUS-009
  entity: customers
  check: exists_in
  columns: [country_code]
  table: lake.silver.country_region
  key: country_code
  severity: warn
  description: Known country
"""
    )
    loaded = rules.load(write(tmp_path, text))
    assert loaded[-1].is_row_level is False


def test_the_committed_catalog_loads():
    catalog = rules.load_all()
    assert {"customers", "country_region"} <= set(catalog)
    (age,) = [rule for rule in catalog["customers"] if rule.id == "CUS-003"]
    assert "216 AND 1320" in age.expression  # months, not years


def test_the_committed_catalog_covers_the_silver_entities():
    """Every Silver table of M2/M4 has a rule file, and every rule belongs to its own entity."""
    catalog = rules.load_all()
    assert {"claims", "customers", "country_region", "payments", "policies", "policy_events"} <= set(catalog)
    ids = {rule.id for entity_rules in catalog.values() for rule in entity_rules}
    assert {"POL-001", "POL-004", "PAY-001", "PAY-004", "CLM-001", "CLM-004", "EVT-001", "EVT-002", "EVT-003"} <= ids
    (sequence,) = [rule for rule in catalog["claims"] if rule.id == "CLM-004"]
    assert "__claim_history" in sequence.expression
    assert sequence.severity == "warn"  # §8.2: counted, never quarantined


BASE = {
    "id": "CUS-090",
    "entity": "customers",
    "check": "not_null",
    "columns": ["customer_id"],
    "severity": "error",
    "description": "Customer id is required",
}


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"entity": ""}, "'entity' is required"),
        ({"severity": "fatal"}, "'severity' must be error or warn"),
        ({"description": ""}, "'description' is required"),
        ({"columns": [1, 2]}, "'columns' must be a list of column names"),
        ({"columns": []}, "check not_null needs 'columns'"),
        ({"check": "expr", "columns": []}, "check expr needs 'expression'"),
        ({"allow_null": "yes"}, "'allow_null' must be true or false"),
        ({"check": "unique", "where": "   "}, "'where' must be a SQL condition"),
    ],
)
def test_load_names_what_is_wrong_with_a_rule(tmp_path, change, message):
    import yaml

    path = write(tmp_path, yaml.safe_dump([{**BASE, **change}]))
    with pytest.raises(rules.RuleError, match=message):
        rules.load(path)


def test_load_rejects_a_rule_that_is_not_a_mapping(tmp_path):
    with pytest.raises(rules.RuleError, match="every rule must be a mapping"):
        rules.load(write(tmp_path, "- just a string\n"))


def test_a_single_column_key_is_added_to_columns_and_unknown_keys_are_kept(tmp_path):
    import yaml

    entry = {**BASE, "columns": [], "column": "email", "owner": "crm-team"}
    (loaded,) = rules.load(write(tmp_path, yaml.safe_dump([entry])))

    assert loaded.columns == ("email",)
    assert loaded.extra == {"owner": "crm-team"}


def test_load_all_needs_the_rule_directory(tmp_path):
    with pytest.raises(rules.RuleError, match="no rule directory"):
        rules.load_all(tmp_path / "missing")


def test_the_rule_file_of_an_entity_ignores_its_system_prefix(tmp_path):
    assert rules.file_for("crm.customers", tmp_path) == tmp_path / "customers.yaml"
