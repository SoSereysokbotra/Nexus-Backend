"""scripts/check_openapi_contracts.py: exported OpenAPI specs vs. contracts/ (spec §14)."""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

SCRIPTS = Path(__file__).resolve().parents[2] / "scripts"


def load(name: str):
    spec = importlib.util.spec_from_file_location(name, SCRIPTS / f"{name}.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[name] = module
    spec.loader.exec_module(module)
    return module


def write(root: Path, relative: str, text: str) -> None:
    path = root / relative
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text, encoding="utf-8")


def write_all_exports(root: Path, module) -> None:
    """Write every exported spec and its committed copy with the same content."""
    for service, files in module.SPECS.items():
        for filename, committed in files:
            write(root, f"services/{service}/target/openapi/{filename}", "openapi: 3.1.0\n")
            write(root, committed.as_posix(), "openapi: 3.1.0\n")


def test_openapi_check_reports_a_missing_export(tmp_path, monkeypatch, capsys):
    module = load("check_openapi_contracts")
    monkeypatch.setattr(module, "REPO_ROOT", tmp_path)
    assert module.main([]) == 1
    err = capsys.readouterr().err
    assert "is missing" in err
    # customer-service has two documents: v1 and v2.
    assert "customer-service-v1.yaml is missing" in err
    assert "customer-service-v2.yaml is missing" in err


def test_openapi_check_reports_a_missing_second_customer_service_export(tmp_path, monkeypatch, capsys):
    module = load("check_openapi_contracts")
    monkeypatch.setattr(module, "REPO_ROOT", tmp_path)
    write_all_exports(tmp_path, module)
    (tmp_path / "services/customer-service/target/openapi/customer-service-v2.yaml").unlink()

    assert module.main([]) == 1
    err = capsys.readouterr().err
    assert "customer-service-v2.yaml is missing" in err
    assert "customer-service-v1.yaml is missing" not in err


def test_openapi_check_detects_a_change_and_update_accepts_it(tmp_path, monkeypatch, capsys):
    module = load("check_openapi_contracts")
    monkeypatch.setattr(module, "REPO_ROOT", tmp_path)
    write_all_exports(tmp_path, module)
    write(tmp_path, "services/claims-service/target/openapi/claims-service-v1.yaml", "openapi: 3.1.0\nnew: 1\n")

    assert module.main([]) == 1
    assert "+new: 1" in capsys.readouterr().err
    assert module.main(["--update"]) == 0
    assert module.main([]) == 0


def test_openapi_check_handles_the_v2_document(tmp_path, monkeypatch, capsys):
    module = load("check_openapi_contracts")
    monkeypatch.setattr(module, "REPO_ROOT", tmp_path)
    write_all_exports(tmp_path, module)
    write(tmp_path, "services/customer-service/target/openapi/customer-service-v2.yaml", "openapi: 3.1.0\nv2: 1\n")

    assert module.main([]) == 1
    err = capsys.readouterr().err
    assert "contracts/crm/customer-service-v2.yaml" in err
    assert "+v2: 1" in err
    assert module.main(["--update"]) == 0
    assert (tmp_path / "contracts/crm/customer-service-v2.yaml").read_text(encoding="utf-8").endswith("v2: 1\n")
    assert module.main([]) == 0
