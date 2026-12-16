import pytest

from ingestion import contracts


def test_every_contract_on_disk_is_valid():
    found = contracts.available()
    assert found == [
        "claims.claims",
        "crm.customers",
        "external.country_region",
        "payment.payments",
        "policy.policies",
        "policy.policy_events",
    ]
    loaded = contracts.load_all()
    assert loaded.keys() == set(found)
    assert loaded["payment.payments"].batch_enabled is False
    assert loaded["policy.policy_events"].kind == "outbox"
    assert loaded["policy.policy_events"].batch_enabled is False


def test_a_file_contract_has_no_watermark():
    contract = contracts.load("external.country_region")
    assert contract.kind == "file" and contract.is_file
    assert contract.batch_enabled is True  # land_external_files feeds Silver through build_silver
    assert contract.watermark == ""
    assert not contract.watermarked
    assert contract.primary_key == ("country_code",)


@pytest.mark.parametrize("name", ["crm.customers", "policy.policies", "payment.payments", "claims.claims"])
def test_contract_shape(name):
    contract = contracts.load(name)
    assert contract.name == name
    assert contract.version == 1
    assert contract.watermark == "updated_at"
    assert contract.watermarked
    assert contract.primary_key
    assert contract.watermark in contract.column_names
    # The watermark column drives the incremental window, so it must be a timestamp.
    assert contract.column(contract.watermark).type == "timestamp"
    # Primary keys identify a record: none may be nullable.
    for key in contract.primary_key:
        assert not contract.column(key).nullable


def test_contract_matches_its_path(tmp_path):
    wrong = tmp_path / "policy" / "customers.yaml"
    wrong.parent.mkdir()
    wrong.write_text((contracts.CONTRACTS_DIR / "crm" / "customers.yaml").read_text(encoding="utf-8"), encoding="utf-8")
    with pytest.raises(contracts.ContractError, match="does not match its path"):
        contracts.parse(wrong)


def _write_contract(tmp_path, body: str):
    path = tmp_path / "crm" / "widgets.yaml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(body, encoding="utf-8")
    return path


BASE = """
contract: crm.widgets
version: 1
source_system: crm
source_entity: widgets
primary_key: [widget_id]
watermark: updated_at
columns:
  - name: widget_id
    type: bigint
    nullable: false
  - name: updated_at
    type: timestamp
    nullable: false
  - name: label
    type: string
"""


def test_valid_contract_parses(tmp_path):
    contract = contracts.parse(_write_contract(tmp_path, BASE))
    assert contract.name == "crm.widgets"
    assert contract.column_names == ("widget_id", "updated_at", "label")
    assert contract.column("label").nullable is True


@pytest.mark.parametrize(
    ("old", "new", "message"),
    [
        ("version: 1", "version: zero", "'version' must be an integer"),
        ("version: 1", "version: 0", "'version' must be >= 1"),
        ("type: string", "type: text", "unknown type 'text'"),
        ("primary_key: [widget_id]", "primary_key: nope", "'primary_key' must be a list"),
        ("primary_key: [widget_id]", "primary_key: []", "'primary_key' must not be empty"),
        ("primary_key: [widget_id]", "primary_key: [nope]", "primary_key names unknown columns"),
        ("primary_key: [widget_id]", "primary_key: [label]", "cannot be nullable"),
        ("watermark: updated_at", "watermark: nope", "'watermark' must name one of the columns"),
        ("watermark: updated_at", "watermark: label", "must be of type timestamp"),
        (
            "  - name: label\n    type: string",
            "  - name: label\n    type: string\n  - name: label\n    type: string",
            "duplicate column",
        ),
        ("  - name: label\n    type: string", "  - name: Label\n    type: string", "invalid column name"),
        ("  - name: label\n    type: string", "  - name: _label\n    type: string", "reserved"),
        (
            "  - name: label\n    type: string",
            "  - name: label2\n    type: text\n    nullable: no",
            "unknown type 'text'",
        ),
        (
            "  - name: label\n    type: string",
            "  - name: label\n    type: string\n    nullable: no\n  - name: label2\n    type: string\n    nullable: 1",
            "must be true or false",
        ),
        ("columns:", "columns_removed:", "'columns' must be a non-empty list"),
        ("contract: crm.widgets", "contract: crm.gadgets", "does not match its path"),
        ("source_entity: widgets", "source_entity: gadgets", "do not match contract"),
        ("contract: crm.widgets", "contract: widgets", "must look like"),
        # Bronze metadata names can never be claimed by a source column.
        ("  - name: label\n    type: string", "  - name: _batch_id\n    type: string", "reserved"),
        ("  - name: label\n    type: string", "  - name: _raw_document\n    type: string", "reserved"),
        ("  - name: label\n    type: string", "  - name: amount\n    type: decimal", "needs a precision"),
        (
            "  - name: label\n    type: string",
            "  - name: amount\n    type: decimal\n    precision: 39\n    scale: 2",
            "needs a precision",
        ),
        (
            "  - name: label\n    type: string",
            "  - name: amount\n    type: decimal\n    precision: 4\n    scale: 5",
            "needs a scale",
        ),
        ("  - name: label\n    type: string", "  - name: label\n    type: string\n    scale: 2", "decimals only"),
        ("  - name: label\n    type: string", "  - name: label\n    type: string\n    nulable: true", "unknown keys"),
        ("watermark: updated_at", "watermark: updated_at\nwatermrk: x", "unknown keys"),
        ("watermark: updated_at", "watermark: updated_at\npromoted: [nope]", "promoted names unknown columns"),
        (
            "watermark: updated_at",
            "watermark: updated_at\npromoted: [widget_id]",
            "must include the primary key and the watermark",
        ),
        ("watermark: updated_at", "watermark: updated_at\npromoted: widget_id", "must be a list"),
    ],
)
def test_invalid_contracts_are_rejected(tmp_path, old, new, message):
    body = BASE.replace(old, new)
    assert body != BASE
    with pytest.raises(contracts.ContractError, match=message):
        contracts.parse(_write_contract(tmp_path, body))


def test_decimal_carries_precision_and_scale(tmp_path):
    body = BASE.replace(
        "  - name: label\n    type: string", "  - name: amount\n    type: decimal\n    precision: 12\n    scale: 2"
    )
    column = contracts.parse(_write_contract(tmp_path, body)).column("amount")
    assert (column.precision, column.scale) == (12, 2)


def test_a_table_source_lands_every_column():
    contract = contracts.load("crm.customers")
    assert not contract.is_document
    assert contract.bronze_columns == contract.columns


def test_a_document_source_lands_only_its_promoted_keys():
    contract = contracts.load("claims.claims")
    assert contract.is_document
    # Spec §5.1: the full document goes to _raw_document; only these become columns.
    assert [c.name for c in contract.bronze_columns] == ["_id", "claim_id", "updated_at"]


def test_mongo_id_is_the_only_underscore_name_a_contract_may_use(tmp_path):
    body = BASE.replace("widget_id", "_id")
    assert contracts.parse(_write_contract(tmp_path, body)).primary_key == ("_id",)


def test_every_decimal_on_disk_has_a_fixed_type():
    for contract in contracts.load_all().values():
        for column in contract.columns:
            if column.type == "decimal":
                assert (column.precision, column.scale) == (12, 2), f"{contract.name}.{column.name}"


def test_openapi_specs_next_to_the_contracts_are_not_data_contracts(tmp_path):
    _write_contract(tmp_path, BASE)
    (tmp_path / "crm" / "customer-service-v1.yaml").write_text("openapi: 3.1.0\n", encoding="utf-8")

    assert contracts.available(directory=tmp_path) == ["crm.widgets"]


def test_missing_contract_reports_the_path(tmp_path):
    with pytest.raises(contracts.ContractError, match="no contract file at"):
        contracts.load("crm.customers", directory=tmp_path)


def test_bad_name_is_rejected(tmp_path):
    with pytest.raises(contracts.ContractError, match="must look like"):
        contracts.load("customers", directory=tmp_path)
