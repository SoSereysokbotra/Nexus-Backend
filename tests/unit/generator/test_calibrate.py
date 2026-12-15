"""Profile calibration from a public dataset (spec §4.6.3).

The datasets themselves are never committed, so these tests use small CSV files written
into a temporary directory, with a registry entry and a download manifest of their own.
"""

from __future__ import annotations

import hashlib
import json
from pathlib import Path

import pytest
import yaml

from generator.calibrate import (
    CalibrationError,
    Dataset,
    calibrate,
    load_mapping,
    load_registry,
)

MEDICAL_ROWS = """age,sex,bmi,children,smoker,region,charges
20,female,27.9,0,no,southwest,1500
22,male,33.8,1,no,southeast,2000
30,female,33.0,3,no,southeast,3000
38,male,22.7,0,no,northwest,6000
40,male,28.9,0,no,northwest,7000
45,female,25.7,0,no,southeast,9000
55,female,33.4,1,no,southeast,12000
62,male,27.7,3,no,northwest,15000
30,male,33.0,0,yes,southeast,30000
"""

AUTO_ROWS = """policy_id,policy_tenure,is_claim
1,0.2,1
2,1.0,0
3,2.0,0
4,3.0,1
5,4.0,0
6,5.0,0
7,6.0,0
8,7.0,0
"""


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    """A downloaded dataset: the CSV files plus the downloader's manifest."""
    source = tmp_path / "external" / "medical_cost"
    source.mkdir(parents=True)
    content = MEDICAL_ROWS.encode()
    (source / "insurance.csv").write_bytes(content)
    (source / "manifest.json").write_text(
        json.dumps(
            {
                "dataset": "medical_cost",
                "title": "fixture",
                "source": "https://example.invalid/fixture",
                "licence": "CC0-1.0",
                "retrieved": "2026-12-13",
                "files": {"insurance.csv": hashlib.sha256(content).hexdigest()},
            }
        ),
        encoding="utf-8",
    )
    return source


def _dataset(sha: str | None = None, files: tuple[str, ...] = ("insurance.csv",)) -> Dataset:
    return Dataset(
        name="medical_cost",
        title="fixture",
        kind="url",
        page="https://example.invalid/fixture",
        licence="CC0-1.0",
        licence_url="https://creativecommons.org/publicdomain/zero/1.0/",
        origin="test fixture",
        location="https://example.invalid/fixture.csv",
        files=files,
        sha256={"insurance.csv": sha} if sha else {},
    )


def _mapping(tmp_path: Path, body: dict) -> Path:
    path = tmp_path / "mapping.yaml"
    path.write_text(yaml.safe_dump(body, sort_keys=False), encoding="utf-8")
    return path


def _medical_mapping(tmp_path: Path) -> Path:
    return _mapping(
        tmp_path,
        {
            "dataset": "medical_cost",
            "profile": "fixture_health",
            "based_on": "default",
            "fits": [
                {
                    "parameter": "policies.annual_premium.HEALTH",
                    "kind": "quantiles_by_age_band",
                    "file": "insurance.csv",
                    "age_column": "age",
                    "value_column": "charges",
                    "filter": {"column": "smoker", "equals": "no"},
                }
            ],
        },
    )


def test_quantiles_by_age_band_fits_the_reference_band_and_the_multipliers(workspace, tmp_path):
    out = tmp_path / "profiles"
    path = calibrate(
        "medical_cost",
        source_dir=workspace,
        output_dir=out,
        registry={"medical_cost": _dataset()},
        mapping_path=_medical_mapping(tmp_path),
    )

    profile = yaml.safe_load(path.read_text(encoding="utf-8"))
    # 35-49 is the reference band: 6,000 and 7,000 and 9,000, median 7,000.
    assert profile["policies"]["annual_premium"]["HEALTH"]["p50"] == 7000
    assert profile["policies"]["annual_premium"]["HEALTH"]["p0"] == 6000
    # Each band's median over the reference median, 7,000: 1,750; 3,000; 13,500. The dataset
    # has nobody aged 65+, so that band keeps the base profile's 2.1.
    assert profile["policies"]["age_multiplier"]["HEALTH"] == [0.25, 0.43, 1.0, 1.93, 2.1]
    # The smoking row is filtered out, so it cannot pull the top quantile up.
    assert profile["policies"]["annual_premium"]["HEALTH"]["p100"] == 9000


def test_a_calibrated_profile_loads_like_any_other(workspace, tmp_path):
    from generator.profile import load_profile

    path = calibrate(
        "medical_cost",
        source_dir=workspace,
        output_dir=tmp_path / "profiles",
        registry={"medical_cost": _dataset()},
        mapping_path=_medical_mapping(tmp_path),
    )
    profile = load_profile(path)
    assert profile.name == "fixture_health"
    assert profile.provenance["calibrated"] == ["policies.annual_premium.HEALTH"]
    assert profile.provenance["licence"] == "CC0-1.0"
    assert profile.provenance["downloaded"] == "2026-12-13"
    assert list(profile.provenance["sha256"]) == ["insurance.csv"]


def test_the_same_input_gives_a_byte_identical_profile(workspace, tmp_path):
    args = {
        "source_dir": workspace,
        "output_dir": tmp_path / "profiles",
        "registry": {"medical_cost": _dataset()},
        "mapping_path": _medical_mapping(tmp_path),
    }
    first = calibrate("medical_cost", **args).read_bytes()
    second = calibrate("medical_cost", force=True, **args).read_bytes()
    assert first == second


def test_an_existing_profile_is_not_replaced_without_force(workspace, tmp_path):
    args = {
        "source_dir": workspace,
        "output_dir": tmp_path / "profiles",
        "registry": {"medical_cost": _dataset()},
        "mapping_path": _medical_mapping(tmp_path),
    }
    calibrate("medical_cost", **args)
    with pytest.raises(CalibrationError, match="already exists"):
        calibrate("medical_cost", **args)


def test_a_changed_file_fails_the_pinned_checksum(workspace, tmp_path):
    with pytest.raises(CalibrationError, match="the registry pins"):
        calibrate(
            "medical_cost",
            source_dir=workspace,
            output_dir=tmp_path / "profiles",
            registry={"medical_cost": _dataset(sha="0" * 64)},
            mapping_path=_medical_mapping(tmp_path),
        )


def test_missing_download_names_the_script(tmp_path):
    with pytest.raises(CalibrationError, match=r"download_public_data.py"):
        calibrate(
            "medical_cost",
            source_dir=tmp_path / "nothing",
            output_dir=tmp_path / "profiles",
            registry={"medical_cost": _dataset()},
            mapping_path=_medical_mapping(tmp_path),
        )


def test_a_rate_fit_annualises_the_exposure(workspace, tmp_path):
    (workspace / "train.csv").write_bytes(AUTO_ROWS.encode())
    manifest = json.loads((workspace / "manifest.json").read_text(encoding="utf-8"))
    manifest["files"]["train.csv"] = hashlib.sha256(AUTO_ROWS.encode()).hexdigest()
    (workspace / "manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

    path = calibrate(
        "medical_cost",
        source_dir=workspace,
        output_dir=tmp_path / "profiles",
        registry={"medical_cost": _dataset(files=("insurance.csv", "train*.csv"))},
        mapping_path=_mapping(
            tmp_path,
            {
                "dataset": "medical_cost",
                "profile": "fixture_auto",
                "based_on": "default",
                "fits": [
                    {
                        "parameter": "claims.frequency_per_policy_year.AUTO",
                        "kind": "rate",
                        "file": "train*.csv",
                        "column": "is_claim",
                        "per_years": 0.5,
                        "filter": {"column": "policy_tenure", "min": 0.5},
                    }
                ],
            },
        ),
    )
    profile = yaml.safe_load(path.read_text(encoding="utf-8"))
    # The 0.2-year policy (which claimed) is filtered out: 1 claim in 7 rows x 0.5 year.
    assert profile["claims"]["frequency_per_policy_year"]["AUTO"] == pytest.approx(0.2857)


def test_the_shipped_mappings_match_their_registry(monkeypatch):
    registry = load_registry()
    for name in registry:
        mapping = load_mapping(name)
        assert mapping["dataset"] == name
        assert mapping["profile"] != mapping["based_on"]


def test_an_unknown_dataset_names_the_known_ones():
    with pytest.raises(CalibrationError, match="unknown dataset"):
        calibrate("no_such_dataset", registry=load_registry())


def test_tampered_csv_fails_checksum_even_when_manifest_is_unchanged(workspace, tmp_path):
    (workspace / "insurance.csv").write_text(MEDICAL_ROWS + "99,male,25.0,0,no,northwest,999999\n", encoding="utf-8")
    with pytest.raises(CalibrationError, match="sha256 on disk"):
        calibrate(
            "medical_cost",
            source_dir=workspace,
            output_dir=tmp_path / "profiles",
            registry={"medical_cost": _dataset()},
            mapping_path=_medical_mapping(tmp_path),
        )


def test_non_finite_numbers_are_ignored():
    from generator.calibrate import _number

    assert _number("inf") is None
    assert _number("-inf") is None
    assert _number("nan") is None
    assert _number("42.5") == 42.5
