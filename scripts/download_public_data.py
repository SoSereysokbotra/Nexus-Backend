"""Download a public dataset for generator calibration (spec §4.6.3, §13).

    uv run scripts/download_public_data.py <dataset> [--force]

The files go to the git-ignored ``data/external/<dataset>/`` and are never committed. Next
to them this script writes ``manifest.json``: the source, the licence, the retrieval date
and the SHA-256 of every file. ``generator calibrate`` needs that manifest, so the profile
it writes can record exactly which bytes it was fitted from.

Two download kinds exist (``generator/calibration/datasets.yaml``):

* ``url``: a direct HTTPS link, pinned by SHA-256 when the registry pins it;
* ``kaggle``: the Kaggle datasets API. The token comes from ``KAGGLE_USERNAME`` and
  ``KAGGLE_KEY``, or from ``kaggle.json`` (in ``KAGGLE_CONFIG_DIR`` or ``~/.kaggle``).
  It is never written to the repository or printed.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import os
import sys
import zipfile
from datetime import UTC, datetime
from fnmatch import fnmatchcase
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))  # `uv run scripts/...` puts scripts/, not the repository root, on the path

from generator.calibrate import EXTERNAL_DIR, CalibrationError, Dataset, load_registry  # noqa: E402

KAGGLE_API = "https://www.kaggle.com/api/v1/datasets/download/{slug}"
TIMEOUT = 120.0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Download a public dataset for calibration (§4.6.3).")
    parser.add_argument("dataset", help="dataset name from generator/calibration/datasets.yaml")
    parser.add_argument("--force", action="store_true", help="replace files that are already downloaded")
    args = parser.parse_args(argv)

    try:
        registry = load_registry()
        if args.dataset not in registry:
            raise CalibrationError(f"unknown dataset {args.dataset!r}; known: {', '.join(sorted(registry))}")
        entry = registry[args.dataset]
        directory = EXTERNAL_DIR / entry.name
        if (directory / "manifest.json").exists() and not args.force:
            raise CalibrationError(f"{entry.name} is already downloaded; pass --force to download it again")

        files = _fetch(entry)
        _check_pins(entry, files)
        _write(entry, files, directory)
    except (CalibrationError, httpx.HTTPError, OSError, zipfile.BadZipFile) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    print(f"{entry.name}: {', '.join(files)} -> {(directory.relative_to(ROOT)).as_posix()}")
    for name, content in files.items():
        print(f"  {name}  sha256 {hashlib.sha256(content).hexdigest()}")
    print(f"next: uv run python -m generator calibrate --dataset {entry.name}")
    print("the raw data is git-ignored; commit the profile, not the dataset.")
    return 0


def _fetch(entry: Dataset) -> dict[str, bytes]:
    """The dataset's files, in memory: one file for a URL, the CSV members of a Kaggle zip."""
    if entry.kind == "url":
        response = httpx.get(entry.location, follow_redirects=True, timeout=TIMEOUT)
        response.raise_for_status()
        name = entry.files[0]
        if any(char in name for char in "*?["):
            name = entry.location.rsplit("/", 1)[-1]
        return {name: response.content}

    user, key = _kaggle_credentials()
    response = httpx.get(
        KAGGLE_API.format(slug=entry.location),
        auth=(user, key),
        follow_redirects=True,
        timeout=TIMEOUT,
    )
    if response.status_code == 403:
        raise CalibrationError(
            f"Kaggle refused the request for {entry.location}: check the token in {_kaggle_token_path()}"
        )
    response.raise_for_status()
    with zipfile.ZipFile(io.BytesIO(response.content)) as archive:
        members = {
            Path(member).name: archive.read(member)
            for member in archive.namelist()
            if not member.endswith("/") and Path(member).suffix.lower() == ".csv"
        }
    if not members:
        raise CalibrationError(f"the archive of {entry.location} holds no CSV file")
    return members


def _check_pins(entry: Dataset, files: dict[str, bytes]) -> None:
    """Each registry pattern must match a downloaded file; a pinned file must match its checksum."""
    for pattern in entry.files:
        if not [name for name in files if fnmatchcase(name, pattern)]:
            raise CalibrationError(f"{entry.name}: no downloaded file matches {pattern!r} ({', '.join(files)})")
    for name, content in files.items():
        digest = hashlib.sha256(content).hexdigest()
        pinned = entry.sha256.get(name) or next((d for p, d in entry.sha256.items() if fnmatchcase(name, p)), None)
        if pinned and pinned != digest:
            raise CalibrationError(f"{entry.name}: {name} sha256 is {digest}, but the registry pins {pinned}")


def _write(entry: Dataset, files: dict[str, bytes], directory: Path) -> None:
    directory.mkdir(parents=True, exist_ok=True)
    for name, content in files.items():
        (directory / name).write_bytes(content)
    manifest = {
        "dataset": entry.name,
        "title": entry.title,
        "source": entry.page,
        "location": entry.location,
        "licence": entry.licence,
        "licence_url": entry.licence_url,
        "retrieved": datetime.now(UTC).date().isoformat(),
        "files": {name: hashlib.sha256(content).hexdigest() for name, content in files.items()},
    }
    (directory / "manifest.json").write_text(json.dumps(manifest, indent=2) + "\n", encoding="utf-8")


def _kaggle_token_path() -> Path:
    return Path(os.environ.get("KAGGLE_CONFIG_DIR", Path.home() / ".kaggle")) / "kaggle.json"


def _kaggle_credentials() -> tuple[str, str]:
    user, key = os.environ.get("KAGGLE_USERNAME"), os.environ.get("KAGGLE_KEY")
    if user and key:
        return user, key
    path = _kaggle_token_path()
    if path.is_file():
        token = json.loads(path.read_text(encoding="utf-8"))
        if token.get("username") and token.get("key"):
            return str(token["username"]), str(token["key"])
    raise CalibrationError(
        "no Kaggle token: set KAGGLE_USERNAME and KAGGLE_KEY, or put kaggle.json in "
        f"{path.parent} (https://www.kaggle.com/settings -> API -> Create New Token)"
    )


if __name__ == "__main__":
    sys.exit(main())
