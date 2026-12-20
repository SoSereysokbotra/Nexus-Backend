"""Check the provisioned Grafana dashboards (spec §12.4).

    uv run python scripts/check_dashboards.py
    uv run python scripts/check_dashboards.py --prometheus-url http://127.0.0.1:9090

Checks, in order:
- the seven expected dashboard JSON files exist and are valid JSON;
- every panel target uses the provisioned Prometheus datasource uid `prometheus`;
- every panel PromQL expression runs without error through the Prometheus API.

Grafana template variables (`$pipeline`, `$entity`, `$stream`, `$service`) are replaced with
`.*` before a query is sent, so the query runs as the "All" selection.

A query that returns no data is not an error: Pushgateway is empty after a restart and some
profiles are often off. Those queries are listed at the end, so a typo in a metric name (which
also returns no data) can be spotted by eye. Exit code 1 means a JSON error, a wrong
datasource, a missing dashboard or a Prometheus query error.
"""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

import httpx

REPO_ROOT = Path(__file__).resolve().parents[1]
DASHBOARD_DIR = REPO_ROOT / "infrastructure/monitoring/grafana/dashboards"
EXPECTED = (
    "01-platform-overview.json",
    "02-ingestion.json",
    "03-streaming-cdc.json",
    "04-data-quality.json",
    "05-spark-jobs.json",
    "06-infrastructure.json",
    "07-applications.json",
)
DATASOURCE_UID = "prometheus"
_VAR = re.compile(r"\$\{(\w+)\}|\$(\w+)")


def resolve_variables(expr: str) -> str:
    """Replace Grafana template variables with the All value (`.*`)."""
    return _VAR.sub(".*", expr)


def iter_targets(panels: list[dict[str, Any]]):
    for panel in panels:
        title = panel.get("title") or f"panel {panel.get('id')}"
        for target in panel.get("targets") or []:
            expr = target.get("expr")
            if expr:
                yield title, target, expr
        for sub in panel.get("panels") or []:
            yield from iter_targets([sub])


def check_json() -> tuple[int, list[tuple[str, str, dict[str, Any], str]]]:
    problems = 0
    found = {p.name for p in DASHBOARD_DIR.glob("*.json")}
    for name in EXPECTED:
        if name not in found:
            print(f"MISSING  {name}", file=sys.stderr)
            problems += 1
    for extra in sorted(found - set(EXPECTED)):
        print(f"EXTRA    {extra} (not one of the seven dashboards)", file=sys.stderr)
        problems += 1

    targets: list[tuple[str, str, dict[str, Any], str]] = []
    for name in EXPECTED:
        path = DASHBOARD_DIR / name
        if not path.is_file():
            continue
        try:
            body = json.loads(path.read_text(encoding="utf-8"))
        except json.JSONDecodeError as err:
            print(f"BAD JSON {name}: {err}", file=sys.stderr)
            problems += 1
            continue
        if not isinstance(body.get("panels"), list):
            print(f"BAD      {name}: no panels list", file=sys.stderr)
            problems += 1
            continue
        for title, target, expr in iter_targets(body["panels"]):
            datasource = target.get("datasource") or {}
            if datasource.get("uid") != DATASOURCE_UID:
                print(
                    f"BAD DS   {name} / {title}: datasource uid is {datasource.get('uid')!r}, "
                    f"expected {DATASOURCE_UID!r}",
                    file=sys.stderr,
                )
                problems += 1
            targets.append((name, title, target, expr))
        print(f"ok JSON  {name} ({len(body['panels'])} panels)")
    return problems, targets


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--prometheus-url", default="http://127.0.0.1:9090", help="Prometheus base URL")
    parser.add_argument("--timeout", type=float, default=10.0, help="HTTP timeout in seconds")
    args = parser.parse_args(argv)

    problems, targets = check_json()
    if not targets:
        return 1 if problems else 0

    no_data: list[tuple[str, str, str]] = []
    base = args.prometheus_url.rstrip("/")
    try:
        with httpx.Client(timeout=args.timeout) as client:
            try:
                probe = client.get(f"{base}/api/v1/query", params={"query": "1"})
                probe.raise_for_status()
            except httpx.HTTPError as err:
                print(f"ERROR    cannot reach Prometheus at {base}: {err}", file=sys.stderr)
                return 1
            for name, title, _target, expr in targets:
                query = resolve_variables(expr)
                try:
                    response = client.get(f"{base}/api/v1/query", params={"query": query})
                    payload = response.json()
                except (httpx.HTTPError, json.JSONDecodeError) as err:
                    print(f"ERROR    {name} / {title}: {err}", file=sys.stderr)
                    problems += 1
                    continue
                if response.status_code != 200 or payload.get("status") != "success":
                    message = payload.get("error") or payload.get("errorType") or response.text
                    print(f"ERROR    {name} / {title}: {message}", file=sys.stderr)
                    problems += 1
                    continue
                result = payload.get("data", {}).get("result", [])
                if not result:
                    no_data.append((name, title, expr.strip().splitlines()[0]))
                print(f"ok query {name} / {title}: {len(result)} series")
    except httpx.HTTPError as err:
        print(f"ERROR    cannot reach Prometheus at {base}: {err}", file=sys.stderr)
        return 1

    print(f"\n{len(targets)} queries checked; {len(no_data)} returned no data (not an error).")
    if no_data:
        print("No data (check that the profile is on / Pushgateway has values, or look for a typo):")
        for name, title, first_line in no_data:
            print(f"  - {name} / {title}: {first_line}")
    if problems:
        print(f"\n{problems} problem(s) found.", file=sys.stderr)
        return 1
    print("All dashboards valid and all PromQL queries succeeded.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
