"""scripts/build_dataset_catalogue.py: the Data API's Gold catalogue vs. the data dictionary (A6)."""

from __future__ import annotations

import importlib.util
import json
import sys
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"


def load():
    spec = importlib.util.spec_from_file_location("build_dataset_catalogue", SCRIPTS / "build_dataset_catalogue.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules["build_dataset_catalogue"] = module
    spec.loader.exec_module(module)
    return module


def test_the_committed_catalogue_matches_the_dictionary():
    module = load()
    assert module.main(["--check"]) == 0, "run: uv run python scripts/build_dataset_catalogue.py"


def test_check_fails_when_the_catalogue_is_out_of_date(tmp_path, monkeypatch, capsys):
    module = load()
    stale = tmp_path / "gold.json"
    stale.write_text("{}\n", encoding="utf-8")
    monkeypatch.setattr(module, "CATALOGUE", stale)
    monkeypatch.setattr(module, "REPO_ROOT", tmp_path)
    assert module.main(["--check"]) == 1
    assert "out of date" in capsys.readouterr().err


def test_every_published_gold_dataset_is_described():
    catalogue = json.loads(load().build())
    names = {entry["name"] for entry in catalogue["datasets"]}
    gold = SCRIPTS / "gold_checksum.py"
    spec = importlib.util.spec_from_file_location("gold_checksum", gold)
    checksum = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(checksum)
    assert set(checksum.GOLD_TABLES) <= names


def test_a_superseded_version_points_at_its_successor():
    catalogue = {entry["name"]: entry for entry in json.loads(load().build())["datasets"]}
    old = catalogue["monthly_revenue"]
    assert old["superseded"] is True
    assert old["supersededBy"] == "monthly_revenue_v2"
    assert old["datasetVersion"] == 1
    assert old["columns"] == catalogue["monthly_revenue_v2"]["columns"]


def test_columns_carry_type_unit_and_nullability():
    catalogue = {entry["name"]: entry for entry in json.loads(load().build())["datasets"]}
    columns = {column["name"]: column for column in catalogue["customer_360"]["columns"]}
    assert columns["lifetime_paid"] == {
        **columns["lifetime_paid"],
        "type": "decimal(18,2)",
        "unit": "USD",
        "nullable": False,
    }
    assert columns["region"]["nullable"] is True
    assert "`" not in columns["email_masked"]["description"]
    assert catalogue["claims_analytics"]["keyColumns"] == ["filed_month", "policy_type", "claim_type"]
