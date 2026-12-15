"""Fit a statistical profile from a downloaded public dataset (spec §4.6.3).

The raw data is never committed. ``scripts/download_public_data.py`` puts it in the
git-ignored ``data/external/<dataset>/`` and writes ``manifest.json`` there with the
licence, the source and the SHA-256 of every file. This module reads that manifest, fits
only the parameters a mapping file names (``generator/calibration/<dataset>.yaml``), and
writes ``generator/profiles/<profile>.yaml``.

A fitted profile starts from an existing profile (``based_on``, normally ``default``) and
overrides the fitted values only. Everything else stays a documented assumption, so a
calibrated profile is always complete and the generator can use it unchanged.

Two fit kinds exist, which is all the current datasets support:

* ``quantiles_by_age_band``: a policy type's annual premium (reference age band) and its
  age multipliers, fitted from a column of annual amounts and the insured's age;
* ``rate``: a claim frequency per policy-year, fitted from a flag column and the number of
  policy-years each row covers.

The result is deterministic: the same files and mapping give a byte-identical profile.
"""

from __future__ import annotations

import bisect
import csv
import fnmatch
import hashlib
import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import yaml

from generator.profile import PROFILES_DIR, ProfileError, parse_profile

ROOT = Path(__file__).resolve().parent.parent
CALIBRATION_DIR = Path(__file__).resolve().parent / "calibration"
REGISTRY_PATH = CALIBRATION_DIR / "datasets.yaml"
EXTERNAL_DIR = ROOT / "data" / "external"

FIT_KINDS = ("quantiles_by_age_band", "rate")


class CalibrationError(ValueError):
    """The dataset or the mapping cannot be used; the message names the cause."""


# ---------------------------------------------------------------- inputs


@dataclass(frozen=True)
class Dataset:
    name: str
    title: str
    kind: str  # "url" or "kaggle"
    page: str
    licence: str
    licence_url: str
    origin: str
    location: str  # a URL, or an "owner/slug" Kaggle dataset
    files: tuple[str, ...]
    sha256: dict[str, str]


def load_registry(path: Path = REGISTRY_PATH) -> dict[str, Dataset]:
    """Every dataset the project may calibrate from, keyed by name."""
    if not path.is_file():
        raise CalibrationError(f"dataset registry not found: {path}")
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    entries = raw.get("datasets")
    if not isinstance(entries, dict) or not entries:
        raise CalibrationError(f"{path.name}: expected a non-empty 'datasets' mapping")
    registry = {}
    for name, entry in entries.items():
        if not isinstance(entry, dict):
            raise CalibrationError(f"{name}: expected a mapping")
        missing = {"title", "kind", "page", "licence", "licence_url", "origin", "files"} - set(entry)
        if missing:
            raise CalibrationError(f"{name}: missing keys {sorted(missing)}")
        location = entry.get("url") if entry["kind"] == "url" else entry.get("slug")
        if not location:
            wanted = "url" if entry["kind"] == "url" else "slug"
            raise CalibrationError(f"{name}: kind {entry['kind']!r} needs {wanted}")
        registry[name] = Dataset(
            name=name,
            title=str(entry["title"]),
            kind=str(entry["kind"]),
            page=str(entry["page"]),
            licence=str(entry["licence"]),
            licence_url=str(entry["licence_url"]),
            origin=str(entry["origin"]).strip(),
            location=str(location),
            files=tuple(str(f) for f in entry["files"]),
            sha256={str(k): str(v) for k, v in (entry.get("sha256") or {}).items()},
        )
    return registry


def load_mapping(dataset: str, path: Path | None = None) -> dict[str, Any]:
    """The mapping that says which public columns fit which profile parameters."""
    path = path or CALIBRATION_DIR / f"{dataset}.yaml"
    if not path.is_file():
        raise CalibrationError(f"mapping not found: {path.name}")
    raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    if not isinstance(raw, dict):
        raise CalibrationError(f"{path.name}: expected a mapping")
    for key in ("dataset", "profile", "based_on", "fits"):
        if key not in raw:
            raise CalibrationError(f"{path.name}: missing key {key!r}")
    if raw["dataset"] != dataset:
        raise CalibrationError(f"{path.name}: dataset is {raw['dataset']!r}, not {dataset!r}")
    if not isinstance(raw["fits"], list) or not raw["fits"]:
        raise CalibrationError(f"{path.name}: 'fits' must be a non-empty list")
    for fit in raw["fits"]:
        if not isinstance(fit, dict) or fit.get("kind") not in FIT_KINDS:
            raise CalibrationError(f"{path.name}: every fit needs a kind from {', '.join(FIT_KINDS)}")
    return raw


def load_manifest(name: str, source_dir: Path | None = None) -> dict[str, Any]:
    """The record the downloader wrote: licence, source, retrieval date and checksums."""
    directory = source_dir or EXTERNAL_DIR / name
    path = directory / "manifest.json"
    if not path.is_file():
        raise CalibrationError(f"{name} is not downloaded: run `uv run scripts/download_public_data.py {name}` first")
    manifest = json.loads(path.read_text(encoding="utf-8"))
    if manifest.get("dataset") != name:
        raise CalibrationError(f"{path}: dataset is {manifest.get('dataset')!r}, not {name!r}")
    return manifest


# ---------------------------------------------------------------- fitting


def calibrate(
    dataset: str,
    *,
    source_dir: Path | None = None,
    output_dir: Path = PROFILES_DIR,
    force: bool = False,
    registry: dict[str, Dataset] | None = None,
    mapping_path: Path | None = None,
) -> Path:
    """Fit the mapping of ``dataset`` and write ``<profile>.yaml``; returns its path."""
    registry = registry or load_registry()
    if dataset not in registry:
        raise CalibrationError(f"unknown dataset {dataset!r}; known: {', '.join(sorted(registry))}")
    mapping = load_mapping(dataset, mapping_path)
    manifest = load_manifest(dataset, source_dir)
    files_dir = source_dir or EXTERNAL_DIR / dataset

    base_path = PROFILES_DIR / f"{mapping['based_on']}.yaml"
    if not base_path.is_file():
        raise CalibrationError(f"base profile not found: {base_path}")
    # Deep-copied through YAML so the parsed structure is exactly a profile file's.
    profile: dict[str, Any] = yaml.safe_load(base_path.read_text(encoding="utf-8"))
    out_name = str(mapping["profile"])
    if out_name == mapping["based_on"]:
        raise CalibrationError("profile must differ from based_on; calibration never overwrites its base")
    target = output_dir / f"{out_name}.yaml"
    if target.exists() and not force:
        raise CalibrationError(f"{target.name} already exists; pass --force to replace it")

    rows_by_file: dict[str, list[dict[str, str]]] = {}
    used: list[str] = []
    report = []
    for fit in mapping["fits"]:
        filename = _resolve_file(dataset, registry[dataset], manifest, str(fit["file"]), files_dir)
        if filename not in rows_by_file:
            rows_by_file[filename] = _read_rows(files_dir / filename)
            used.append(filename)
        report.append(f"{fit['parameter']}: {_apply(profile, fit, rows_by_file[filename], dataset)}")

    profile["profile"] = out_name
    profile["provenance"] = {
        "dataset": dataset,
        "title": registry[dataset].title,
        "source": registry[dataset].page,
        "licence": registry[dataset].licence,
        "downloaded": manifest.get("retrieved"),
        "sha256": {name: manifest["files"][name] for name in used},
        "calibrated": [str(fit["parameter"]) for fit in mapping["fits"]],
        "assumed": list(mapping.get("assumed") or ["all other parameters"]),
        "notes": str(mapping.get("notes") or "").strip() or None,
    }
    try:
        parse_profile(profile)  # a calibrated profile must load like any other
    except ProfileError as exc:
        raise CalibrationError(f"fitted profile is invalid: {exc}") from None

    output_dir.mkdir(parents=True, exist_ok=True)
    target.write_text(_render(profile, registry[dataset], report), encoding="utf-8")
    return target


def _resolve_file(dataset: str, entry: Dataset, manifest: dict[str, Any], requested: str, files_dir: Path) -> str:
    """The file name the mapping asks for (a glob), checked against the download and its checksum."""
    available = sorted(manifest.get("files") or {})
    matches = [name for name in available if fnmatch.fnmatchcase(name, requested)]
    if len(matches) != 1:
        raise CalibrationError(
            f"{dataset}: mapping reads {requested!r}, which matches {len(matches)} of "
            f"{', '.join(available) or 'no files'}"
        )
    requested = matches[0]
    path = files_dir / requested
    if not path.is_file():
        raise CalibrationError(f"{dataset}: {requested} is missing from {files_dir}")
    with path.open("rb") as handle:
        actual = hashlib.file_digest(handle, "sha256").hexdigest()
    recorded = manifest["files"][requested]
    if actual != recorded:
        raise CalibrationError(
            f"{dataset}: {requested} sha256 on disk is {actual}, expected {recorded} from manifest; "
            "re-download the dataset"
        )
    pinned = entry.sha256.get(requested)
    if pinned is None:
        pin_key = next((pattern for pattern in entry.sha256 if fnmatch.fnmatchcase(requested, pattern)), None)
        pinned = entry.sha256[pin_key] if pin_key else None
    if pinned and pinned != actual:
        raise CalibrationError(
            f"{dataset}: {requested} sha256 is {actual}, but the registry pins {pinned}; the source changed"
        )
    return requested


def _apply(profile: dict[str, Any], fit: dict[str, Any], rows: list[dict[str, str]], dataset: str) -> str:
    """Fits one mapping entry into ``profile`` in place; returns the report line."""
    if fit["kind"] == "quantiles_by_age_band":
        return _fit_quantiles_by_age_band(profile, fit, rows, dataset)
    return _fit_rate(profile, fit, rows, dataset)


def _split(parameter: str, want: tuple[str, str], dataset: str) -> str:
    parts = parameter.split(".")
    if len(parts) != 3 or (parts[0], parts[1]) != want:
        raise CalibrationError(f"{dataset}: {parameter!r} is not of the form {'.'.join(want)}.<key>")
    return parts[2]


def _fit_quantiles_by_age_band(
    profile: dict[str, Any], fit: dict[str, Any], rows: list[dict[str, str]], dataset: str
) -> str:
    policy_type = _split(str(fit["parameter"]), ("policies", "annual_premium"), dataset)
    for key in ("age_column", "value_column"):
        if key not in fit:
            raise CalibrationError(f"{dataset}: quantiles_by_age_band needs {key!r}")
    bands = [int(b) for b in profile["policies"]["age_bands"]]
    multipliers = profile["policies"]["age_multiplier"].get(policy_type)
    if multipliers is None:
        raise CalibrationError(f"{dataset}: profile has no age_multiplier for {policy_type}")
    ones = [i for i, m in enumerate(multipliers) if math.isclose(float(m), 1.0, abs_tol=1e-9)]
    if len(ones) != 1:
        raise CalibrationError(f"{dataset}: age_multiplier.{policy_type} needs exactly one 1.0 as the reference band")
    reference = ones[0]

    grouped: dict[int, list[float]] = {b: [] for b in bands}
    for row in rows:
        if not _keep(row, fit.get("filter")):
            continue
        age = _number(row.get(str(fit["age_column"])))
        value = _number(row.get(str(fit["value_column"])))
        if age is None or value is None or value <= 0:
            continue
        band = max(_bisect(bands, age) - 1, 0)
        grouped[bands[band]].append(value)

    reference_band = bands[reference]
    if not grouped[reference_band]:
        raise CalibrationError(f"{dataset}: no usable rows for the reference age band {reference_band}+")
    # A band the dataset does not cover keeps its assumed multiplier, and the report says so.
    empty = [b for b, values in grouped.items() if not values]
    medians = {band: _median(values) for band, values in grouped.items() if values}
    base_median = medians[reference_band]
    fitted_multipliers = [
        round(medians[b] / base_median, 2) if medians.get(b) else float(multipliers[i]) for i, b in enumerate(bands)
    ]

    keys = list(profile["policies"]["annual_premium"][policy_type])
    fitted = _quantiles(grouped[reference_band], [_prob(key) for key in keys])
    profile["policies"]["annual_premium"][policy_type] = {key: round(q) for key, q in zip(keys, fitted, strict=True)}
    profile["policies"]["age_multiplier"][policy_type] = fitted_multipliers

    n = len(grouped[reference_band])
    line = f"reference band {reference_band}+ (n={n:,}), age multipliers {fitted_multipliers}"
    if empty:
        line += f"; no rows for band(s) {', '.join(map(str, empty))}, which keep the base multipliers"
    return line


def _fit_rate(profile: dict[str, Any], fit: dict[str, Any], rows: list[dict[str, str]], dataset: str) -> str:
    policy_type = _split(str(fit["parameter"]), ("claims", "frequency_per_policy_year"), dataset)
    for key in ("column", "per_years"):
        if key not in fit:
            raise CalibrationError(f"{dataset}: rate needs {key!r}")
    per_years = float(fit["per_years"])
    if per_years <= 0:
        raise CalibrationError(f"{dataset}: per_years must be > 0")
    claims = 0
    used = 0
    for row in rows:
        if not _keep(row, fit.get("filter")):
            continue
        flagged = _truthy(row.get(str(fit["column"])))
        if flagged is None:
            continue
        used += 1
        claims += int(flagged)
    if used == 0:
        raise CalibrationError(f"{dataset}: no usable rows for {fit['parameter']}")
    rate = claims / (used * per_years)
    profile["claims"]["frequency_per_policy_year"][policy_type] = round(rate, 4)
    return f"{claims:,} claims in {used:,} rows x {per_years:g} years = {rate:.4f} per policy-year"


# ---------------------------------------------------------------- helpers


def _read_rows(path: Path) -> list[dict[str, str]]:
    try:
        with path.open(newline="", encoding="utf-8-sig") as handle:
            return list(csv.DictReader(handle))
    except OSError as exc:
        raise CalibrationError(f"cannot read {path.name}: {exc}") from None


def _keep(row: dict[str, str], spec: Any) -> bool:
    """Applies a mapping's optional ``filter``: {column, equals} or {column, min}."""
    if not spec:
        return True
    column = str(spec.get("column"))
    raw = row.get(column)
    if "equals" in spec:
        return raw is not None and raw.strip().casefold() == str(spec["equals"]).strip().casefold()
    if "min" in spec:
        value = _number(raw)
        return value is not None and value >= float(spec["min"])
    raise CalibrationError(f"filter on {column!r} needs 'equals' or 'min'")


def _number(value: Any) -> float | None:
    if value is None or isinstance(value, bool):
        return None
    try:
        number = float(str(value).strip())
    except ValueError:
        return None
    return number if math.isfinite(number) else None


def _truthy(value: Any) -> bool | None:
    """1/0, true/false or yes/no as a flag; anything else is not a usable row."""
    if value is None:
        return None
    text = str(value).strip().casefold()
    if text in ("1", "1.0", "true", "t", "yes", "y"):
        return True
    if text in ("0", "0.0", "false", "f", "no", "n"):
        return False
    return None


def _bisect(bands: list[int], value: float) -> int:
    return bisect.bisect_right(bands, value)


def _median(values: list[float]) -> float:
    return _quantiles(values, [0.5])[0]


def _quantiles(values: list[float], probs: list[float]) -> list[float]:
    """Linear interpolation between order statistics, i.e. ``numpy.percentile``'s default."""
    ordered = sorted(values)
    if not ordered:
        raise CalibrationError("cannot take quantiles of an empty sample")
    last = len(ordered) - 1
    out = []
    for prob in probs:
        position = prob * last
        low = math.floor(position)
        high = min(low + 1, last)
        out.append(ordered[low] + (ordered[high] - ordered[low]) * (position - low))
    return out


def _prob(key: str) -> float:
    return float(str(key)[1:]) / 100


def _render(profile: dict[str, Any], entry: Dataset, report: list[str]) -> str:
    """The profile file: a header that says where every number came from, then the YAML."""
    header = [
        f"# Calibrated generator profile (spec §4.6.3), fitted from: {entry.title}",
        f"# Source: {entry.page}",
        f"# Licence: {entry.licence} ({entry.licence_url})",
        "# Every parameter NOT listed under provenance.calibrated is an assumption carried",
        "# over from the base profile. The raw dataset is not committed; see",
        "# docs/data-sources.md for the checksum and how to reproduce this file.",
        "#",
        *[f"# {line}" for line in report],
        "",
    ]
    body = yaml.safe_dump(profile, sort_keys=False, allow_unicode=True, width=110, default_flow_style=False)
    return "\n".join(header) + body
