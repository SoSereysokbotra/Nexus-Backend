"""Compare the services' exported OpenAPI specs with the committed ones in contracts/ (spec §14).

    ./mvnw -B -ntp verify                                   # in services/: writes target/openapi/*.yaml
    uv run python scripts/check_openapi_contracts.py        # fails on any difference (CI)
    uv run python scripts/check_openapi_contracts.py --update   # accept the new specs, then commit them

A changed API is a contract change for every consumer (the Python extractors, the simulator,
and from M2 the Claims API consumer contract test). It has to show up as a diff in
contracts/ in the same pull request, so it is reviewed rather than slipping through.
"""

from __future__ import annotations

import argparse
import difflib
import shutil
import sys
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]

# service -> [(exported file name in target/openapi, committed spec next to the data
# contracts of the same source system)]. customer-service has one document per API version
# (spec §11): v1 and v2.
SPECS: dict[str, list[tuple[str, Path]]] = {
    "customer-service": [
        ("customer-service-v1.yaml", Path("contracts/crm/customer-service-v1.yaml")),
        ("customer-service-v2.yaml", Path("contracts/crm/customer-service-v2.yaml")),
    ],
    "policy-service": [("policy-service-v1.yaml", Path("contracts/policy/policy-service-v1.yaml"))],
    "payment-service": [("payment-service-v1.yaml", Path("contracts/payment/payment-service-v1.yaml"))],
    "claims-service": [("claims-service-v1.yaml", Path("contracts/claims/claims-service-v1.yaml"))],
}


def exported(service: str, filename: str) -> Path:
    return REPO_ROOT / "services" / service / "target" / "openapi" / filename


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--update", action="store_true", help="copy the exported specs over the committed ones")
    args = parser.parse_args(argv)

    problems = 0
    for service, files in SPECS.items():
        for filename, committed_rel in files:
            problems += _check(service, filename, committed_rel, update=args.update)
    if problems and not args.update:
        print(
            "\nThe services' API differs from contracts/. If the change is intended, run "
            "`uv run python scripts/check_openapi_contracts.py --update` and commit contracts/ "
            "in the same pull request.",
            file=sys.stderr,
        )
    return 1 if problems else 0


def _check(service: str, filename: str, committed_rel: Path, *, update: bool) -> int:
    """Compare one exported document with its committed copy; returns 1 on a problem."""
    source, committed = exported(service, filename), REPO_ROOT / committed_rel
    if not source.is_file():
        print(
            f"error: {source.relative_to(REPO_ROOT)} is missing; run `./mvnw -B -ntp verify` in services/ "
            "(the *ApiIT integration tests export it)",
            file=sys.stderr,
        )
        return 1
    new = source.read_text(encoding="utf-8")
    old = committed.read_text(encoding="utf-8") if committed.is_file() else ""
    if new == old:
        print(f"ok       {committed_rel.as_posix()}")
        return 0
    if update:
        committed.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(source, committed)
        print(f"updated  {committed_rel.as_posix()}")
        return 0
    print(f"CHANGED  {committed_rel.as_posix()}", file=sys.stderr)
    sys.stderr.writelines(
        difflib.unified_diff(
            old.splitlines(keepends=True),
            new.splitlines(keepends=True),
            fromfile=f"{committed_rel.as_posix()} (committed)",
            tofile=f"{source.relative_to(REPO_ROOT).as_posix()} (exported)",
        )
    )
    return 1


if __name__ == "__main__":
    sys.exit(main())
