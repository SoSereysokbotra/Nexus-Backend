"""infrastructure/superset/assets: the example dashboard bundle references and Gold columns."""

from __future__ import annotations

import ast
from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]
ASSETS = ROOT / "infrastructure" / "superset" / "assets"
GOLD = ROOT / "processing" / "gold"


def load_yaml(path: Path) -> dict:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def files(folder: str) -> list[Path]:
    return sorted((ASSETS / folder).rglob("*.yaml"))


def term_constants() -> dict[str, str]:
    """String constants in processing/gold/terms.py (for example MONEY = 'decimal(18,2)')."""
    tree = ast.parse((GOLD / "terms.py").read_text(encoding="utf-8"))
    constants: dict[str, str] = {}
    for node in tree.body:
        if isinstance(node, ast.Assign) and len(node.targets) == 1 and isinstance(node.targets[0], ast.Name):
            if isinstance(node.value, ast.Constant) and isinstance(node.value.value, str):
                constants[node.targets[0].id] = node.value.value
        elif (
            isinstance(node, ast.AnnAssign)
            and isinstance(node.target, ast.Name)
            and isinstance(node.value, ast.Constant)
            and isinstance(node.value.value, str)
        ):
            constants[node.target.id] = node.value.value
    return constants


def literal_columns(node: ast.AST, terms: dict[str, str]) -> list[tuple[str, str]]:
    if not isinstance(node, (ast.Tuple, ast.List)):
        raise AssertionError("COLUMNS must be a tuple of (name, type) pairs")
    result: list[tuple[str, str]] = []
    for pair in node.elts:
        if not isinstance(pair, ast.Tuple) or len(pair.elts) != 2:
            raise AssertionError("COLUMNS entries must be (name, type) pairs")
        values = []
        for item in pair.elts:
            if isinstance(item, ast.Constant) and isinstance(item.value, str):
                values.append(item.value)
            elif isinstance(item, ast.Attribute) and isinstance(item.value, ast.Name) and item.value.id == "terms":
                values.append(terms[item.attr])
            else:
                raise AssertionError(f"unsupported COLUMNS value: {ast.dump(item)}")
        result.append((values[0], values[1]))
    return result


def is_columns_assignment(node: ast.stmt) -> bool:
    if isinstance(node, ast.AnnAssign):
        return isinstance(node.target, ast.Name) and node.target.id == "COLUMNS"
    return isinstance(node, ast.Assign) and any(
        isinstance(target, ast.Name) and target.id == "COLUMNS" for target in node.targets
    )


def gold_columns(module_name: str, terms: dict[str, str] | None = None) -> list[tuple[str, str]]:
    """Read COLUMNS from processing/gold without importing pyspark (unit tests have no pyspark)."""
    terms = terms or term_constants()
    tree = ast.parse((GOLD / f"{module_name}.py").read_text(encoding="utf-8"))
    for node in tree.body:
        if isinstance(node, (ast.AnnAssign, ast.Assign)) and is_columns_assignment(node):
            return literal_columns(node.value, terms)
        if (
            isinstance(node, ast.ImportFrom)
            and node.module
            and node.module.startswith("processing.gold")
            and any(alias.name == "COLUMNS" for alias in node.names)
        ):
            return gold_columns(node.module.split(".")[-1], terms)
    raise AssertionError(f"no COLUMNS found in processing/gold/{module_name}.py")


def test_the_bundle_references_resolve_from_database_to_dashboard():
    metadata = load_yaml(ASSETS / "metadata.yaml")
    assert metadata["version"] == "1.0.0"
    assert metadata["type"] == "Dashboard", "superset import-dashboards accepts metadata type Dashboard"

    databases = {entry["uuid"]: entry for entry in (load_yaml(path) for path in files("databases"))}
    assert len(databases) == 1
    database = next(iter(databases.values()))
    assert database["database_name"] == "Trino Gold"
    assert database["sqlalchemy_uri"] == "trino://superset@trino:8080/lake"
    for flag in ("expose_in_sqllab", "allow_run_async", "allow_ctas", "allow_cvas", "allow_dml"):
        assert database[flag] is False, f"Trino Gold must not allow {flag}"
    assert database.get("allow_file_upload", database.get("allow_csv_upload")) is False

    datasets = {entry["uuid"]: entry for entry in (load_yaml(path) for path in files("datasets"))}
    assert {dataset["table_name"] for dataset in datasets.values()} == {"monthly_revenue_v2", "claims_analytics"}
    for dataset in datasets.values():
        assert dataset["database_uuid"] in databases
        assert dataset["schema"] == "gold"
        assert dataset["catalog"] is None
        assert dataset["version"] == "1.0.0"
        names = [column["column_name"] for column in dataset["columns"]]
        assert len(names) == len(set(names)), f"duplicate column in {dataset['table_name']}"
        metric_names = [metric["metric_name"] for metric in dataset["metrics"]]
        assert len(metric_names) == len(set(metric_names)), f"duplicate metric in {dataset['table_name']}"
        assert all(metric["expression"] for metric in dataset["metrics"])

    charts = {entry["uuid"]: entry for entry in (load_yaml(path) for path in files("charts"))}
    assert len(charts) == 5
    for chart in charts.values():
        assert chart["dataset_uuid"] in datasets
        dataset = datasets[chart["dataset_uuid"]]
        params = chart["params"]
        assert params["viz_type"] == chart["viz_type"]
        column_names = {column["column_name"] for column in dataset["columns"]}
        metric_names = {metric["metric_name"] for metric in dataset["metrics"]}
        if "x_axis" in params:
            assert params["x_axis"] in column_names
        assert set(params.get("groupby") or []) <= column_names
        assert set(params.get("all_columns") or []) <= column_names
        if isinstance(params.get("metric"), str):
            assert params["metric"] in metric_names
        for metric in params.get("metrics") or []:
            if isinstance(metric, str):
                assert metric in metric_names
        assert chart["version"] == "1.0.0"

    dashboards = list(files("dashboards"))
    assert len(dashboards) == 1
    dashboard = load_yaml(dashboards[0])
    assert dashboard["dashboard_title"] == "Nexus Gold: Revenue and Claims"
    assert dashboard["published"] is True
    assert dashboard["version"] == "1.0.0"
    position = dashboard["position"]
    assert position["DASHBOARD_VERSION_KEY"] == "v2"
    assert position["ROOT_ID"]["children"] == ["GRID_ID"]

    chart_entries = {
        key: entry for key, entry in position.items() if isinstance(entry, dict) and entry.get("type") == "CHART"
    }
    assert {entry["meta"]["uuid"] for entry in chart_entries.values()} == set(charts)
    for entry in chart_entries.values():
        assert entry["meta"]["chartId"] in range(1, 6)
        assert entry["meta"]["sliceName"] == charts[entry["meta"]["uuid"]]["slice_name"]
        assert entry["parents"] == ["ROOT_ID", "GRID_ID", entry["parents"][-1]]
    for row_id in position["GRID_ID"]["children"]:
        row = position[row_id]
        assert row["type"] == "ROW"
        for chart_id in row["children"]:
            assert position[chart_id]["type"] == "CHART"
            assert chart_id in position[row_id]["children"]


def test_dataset_columns_match_the_gold_build_code():
    datasets = {entry["table_name"]: entry for entry in (load_yaml(path) for path in files("datasets"))}
    for table_name in ("monthly_revenue_v2", "claims_analytics"):
        dataset = datasets[table_name]
        expected = gold_columns(table_name)
        actual = [(column["column_name"], column["type"]) for column in dataset["columns"]]
        assert actual == expected, f"{table_name} dataset columns must match processing/gold/{table_name}.py"
        for column in dataset["columns"]:
            assert column["is_dttm"] == (column["type"] == "date")
