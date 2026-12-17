"""Build the Data API's Gold catalogue from the Gold data dictionary (spec §7.6, A6).

    uv run python scripts/build_dataset_catalogue.py           # rewrite the catalogue
    uv run python scripts/build_dataset_catalogue.py --check   # fail if it is out of date (CI)

``docs/data-dictionary/gold.md`` is where a Gold column's meaning is written. The Data API
serves those meanings in ``/v1/datasets/{name}``, so it reads a JSON copy built from the
dictionary by this script, and a unit test fails when the copy is out of date. Types come from
Trino at run time; this file only carries the words.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
DICTIONARY = REPO_ROOT / "docs" / "data-dictionary" / "gold.md"
CATALOGUE = REPO_ROOT / "services" / "data-api-service" / "src" / "main" / "resources" / "catalogue" / "gold.json"

# Not in the dictionary: who answers for the data, and when it changes (§9.1).
OWNER = "Data Engineering"
REFRESH = "Daily at 02:00 UTC by publish_gold (§9.1), and after a backfill"
CODE = re.compile(r"`([^`]+)`")


def unit(name: str, kind: str) -> str | None:
    if kind == "decimal(18,2)":
        return "USD"
    if kind == "decimal(10,4)":
        return "ratio"
    if name.endswith("_days"):
        return "days"
    return None


def plain(text: str) -> str:
    """Markdown to the plain words a page shows: no code ticks, bold or link targets."""
    text = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", text)
    return text.replace("`", "").replace("**", "").strip()


def nullable(meaning: str) -> bool:
    """The dictionary says when a column can be null; "never null" means it cannot."""
    lowered = meaning.lower()
    return bool(re.search(r"\bnull\b", lowered)) and "never null" not in lowered


def rows(lines: list[str]) -> list[list[str]]:
    """The cells of a Markdown table's body rows."""
    body = [line for line in lines if line.startswith("|")][2:]
    return [[cell.strip() for cell in line.strip().strip("|").split("|")] for line in body]


def tables(section: list[str]) -> list[list[str]]:
    """Consecutive table lines in a section, one list per table."""
    found: list[list[str]] = []
    current: list[str] = []
    for line in section:
        if line.startswith("|"):
            current.append(line)
        elif current:
            found.append(current)
            current = []
    if current:
        found.append(current)
    return found


def questions(preamble: list[str]) -> dict[str, str]:
    """The index table at the top: dataset -> its business question, without the (Qn) tag."""
    index = tables(preamble)[0]
    return {CODE.findall(cells[0])[0]: plain(re.sub(r"\s*\(Q[\d, Q]+\)$", "", cells[1])) for cells in rows(index)}


def dataset(name: str, section: list[str], question: str) -> dict[str, object]:
    about, columns = tables(section)[:2]
    props = {key: value for key, value in rows(about)}
    grain = props.get("Grain") or props["Grain and key"]
    if "Key" in props:
        keys = CODE.findall(props["Key"])
    elif ";" in grain:
        keys = CODE.findall(grain.split(";")[-1])
    else:
        keys = CODE.findall(grain)
    partitioning = props.get("Partitioning", "none")
    version = re.search(r"\bv(\d+)\b", props.get("Dataset version", "v1"))
    entries = []
    for cells in rows(columns):
        names, kind, meaning = cells[0], cells[1], " | ".join(cells[2:])
        for column in CODE.findall(names):
            entries.append(
                {
                    "name": column,
                    "type": kind,
                    "description": plain(meaning),
                    "nullable": nullable(meaning),
                    "unit": unit(column, kind),
                }
            )
    return {
        "name": name,
        "question": question,
        "datasetVersion": int(version.group(1)) if version else 1,
        "superseded": False,
        "supersededBy": None,
        "owner": props.get("Owner", OWNER),
        "grain": plain(grain.split(";")[0]),
        "refresh": REFRESH,
        "inputs": CODE.findall(props["Inputs"]),
        "keyColumns": keys,
        "partitioning": None if partitioning.startswith("none") else CODE.findall(partitioning)[0],
        "columns": entries,
    }


def superseded(name: str, by: dict[str, object]) -> dict[str, object]:
    """A superseded version has no tables of its own: it has its successor's shape (§7.4)."""
    return {**by, "name": name, "datasetVersion": 1, "superseded": True, "supersededBy": by["name"]}


def build() -> str:
    lines = DICTIONARY.read_text(encoding="utf-8").splitlines()
    starts = [i for i, line in enumerate(lines) if line.startswith("## `gold.")]
    asked = questions(lines[: starts[0]])
    current: dict[str, dict[str, object]] = {}
    old: list[tuple[str, list[str]]] = []
    for index, start in enumerate(starts):
        end = starts[index + 1] if index + 1 < len(starts) else len(lines)
        name = CODE.findall(lines[start])[0].removeprefix("gold.")
        section = lines[start:end]
        if "superseded" in section[0]:
            old.append((name, section))
        else:
            current[name] = dataset(name, section, asked[name])
    datasets = list(current.values())
    for name, section in old:
        successor = next(code for line in section[1:] for code in CODE.findall(line) if code.startswith("gold."))
        datasets.append(superseded(name, current[successor.removeprefix("gold.")]))
    return (
        json.dumps({"source": "docs/data-dictionary/gold.md", "datasets": datasets}, indent=2, ensure_ascii=False)
        + "\n"
    )


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--check", action="store_true", help="fail if the catalogue is out of date")
    args = parser.parse_args(argv)
    built = build()
    if args.check:
        current = CATALOGUE.read_text(encoding="utf-8") if CATALOGUE.is_file() else ""
        if current != built:
            print(
                f"{CATALOGUE.relative_to(REPO_ROOT)} is out of date; run scripts/build_dataset_catalogue.py",
                file=sys.stderr,
            )
            return 1
        print("ok: the catalogue matches the Gold data dictionary")
        return 0
    CATALOGUE.write_text(built, encoding="utf-8", newline="\n")
    print(f"wrote {CATALOGUE.relative_to(REPO_ROOT)}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
