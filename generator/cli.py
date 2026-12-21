"""Command line: ``uv run python -m generator <command>`` (spec §4.6.2).

    seed            bulk initial load through the legacy import path
    simulate        continuous traffic through the service APIs
    report          realism check of the data in the databases against a profile
    inject-defects  a later legacy batch import, at the profile's defect rates
    calibrate       fit a profile from a downloaded public dataset (§4.6.3)

Not built yet: ``seed --from-dataset`` (it waits for the public-dataset decision, spec §17
Q11/Q12).
"""

from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import UTC, date, datetime
from pathlib import Path

from generator.calibrate import CalibrationError
from generator.profile import LEGACY_DEFECTS, ProfileError, load_profile

SIZES = {"small": 10_000, "medium": 100_000, "large": 500_000}
DEFAULT_SEED = 20261211
# inject-defects batches use customer indices far above any seed size, so their random
# streams never repeat a seeded customer's.
INJECT_INDEX_BASE = 1_000_000_000


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        return args.handler(args)
    except (ProfileError, RuntimeError, CalibrationError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("interrupted", file=sys.stderr)
        return 130


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="generator", description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    sub = parser.add_subparsers(dest="command", required=True)

    seed = sub.add_parser("seed", help="bulk initial load through the legacy import path (§4.6.8)")
    seed.add_argument(
        "--size",
        choices=SIZES,
        default="small",
        help="small: 10k customers, medium: 100k, large: 500k (default: small)",
    )
    seed.add_argument("--customers", type=int, help="exact number of customers; overrides --size")
    _common(seed)
    seed.add_argument("--no-defects", action="store_true", help="a clean dataset: every defect rate set to 0")
    seed.add_argument(
        "--reset", action="store_true", help="delete all existing rows first (otherwise the databases must be empty)"
    )
    seed.set_defaults(handler=_seed)

    report = sub.add_parser("report", help="realism check against a profile (§4.6.7)")
    report.add_argument("--profile", default="default")
    report.add_argument(
        "--as-of",
        type=date.fromisoformat,
        default=None,
        help="the as-of date the data was generated for (default: today, UTC)",
    )
    report.add_argument("--manifest", type=Path, help="also check row counts against this seed manifest")
    report.add_argument("--json", type=Path, help="write the report as JSON to this file")
    report.set_defaults(handler=_report)

    inject = sub.add_parser("inject-defects", help="a later legacy batch import with defects (§4.6.6)")
    inject.add_argument("--customers", type=int, default=200, help="customers in the batch (default: 200)")
    inject.add_argument(
        "--batch", type=int, default=None, help="batch number, part of the random stream (default: from the clock)"
    )
    inject.add_argument(
        "--rate", type=float, default=None, help="use this rate for every defect type instead of the profile's"
    )
    _common(inject)
    inject.set_defaults(handler=_inject)

    simulate = sub.add_parser("simulate", help="realistic traffic through the service APIs (§4.6.2)")
    simulate.add_argument("--rate", type=float, default=5.0, help="actions per second (default: 5)")
    simulate.add_argument("--duration", type=float, default=None, help="stop after this many seconds")
    simulate.add_argument("--actions", type=int, default=None, help="stop after this many actions")
    simulate.add_argument("--profile", default="default")
    simulate.add_argument("--seed", type=int, default=None, help="random seed (default: from the clock)")
    simulate.add_argument(
        "--api-version",
        choices=("v1", "v2"),
        default="v1",
        help="customer-service API version: v1 (default) or v2 (strict email validation)",
    )
    simulate.set_defaults(handler=_simulate)

    calibrate_cmd = sub.add_parser("calibrate", help="fit a profile from a downloaded public dataset (§4.6.3)")
    calibrate_cmd.add_argument("--dataset", required=True, help="a dataset from generator/calibration/datasets.yaml")
    calibrate_cmd.add_argument("--force", action="store_true", help="replace an existing profile file")
    calibrate_cmd.set_defaults(handler=_calibrate)
    return parser


def _common(p: argparse.ArgumentParser) -> None:
    p.add_argument("--profile", default="default", help="profile name or YAML path (default: default)")
    p.add_argument("--seed", type=int, default=DEFAULT_SEED, help=f"random seed (default: {DEFAULT_SEED})")
    p.add_argument(
        "--as-of",
        type=date.fromisoformat,
        default=None,
        help="history ends at 00:00 UTC of this date (default: today, UTC)",
    )


def _today() -> date:
    return datetime.now(UTC).date()


def _progress(done: int, total: int, started: float) -> None:
    rate = done / max(time.monotonic() - started, 1e-9)
    print(f"\r  {done:,}/{total:,} customers ({rate:,.0f}/s)", end="", file=sys.stderr, flush=True)


# ---------------------------------------------------------------- seed


def _seed(args: argparse.Namespace) -> int:
    from generator.legacy import LegacyWriter, ensure_empty
    from generator.manifest import Manifest
    from generator.sources import load_env
    from generator.world import WorldBuilder

    load_env()
    profile = load_profile(args.profile)
    if args.no_defects:
        profile = profile.with_defects({})
    as_of = args.as_of or _today()
    customers = args.customers or SIZES[args.size]

    with LegacyWriter() as writer:
        if args.reset:
            deleted = writer.reset()
            print("reset: deleted " + ", ".join(f"{t} {n:,}" for t, n in deleted.items()), file=sys.stderr)
        ensure_empty(writer.row_counts())
        manifest = Manifest(
            "seed",
            path="legacy",
            profile=profile.name,
            seed=args.seed,
            as_of=as_of,
            customers=customers,
            defect_rates=profile.defects,
        )
        builder = WorldBuilder(profile, seed=args.seed, as_of=as_of, ids=writer.ids)
        started = time.monotonic()
        for i, bundle in enumerate(builder.bundles(customers), start=1):
            writer.add(bundle)
            if i % 1000 == 0 or i == customers:
                _progress(i, customers, started)
        print(file=sys.stderr)
        writer.commit()
        manifest.defects(builder.defects, path="legacy")
        for entity, ranges in writer.written_ranges().items():
            manifest.written(entity, ranges)
        manifest.close(writer.counts, defects=len(builder.defects))

    print(
        f"seed: {', '.join(f'{t} {n:,}' for t, n in writer.counts.items())} "
        f"({len(builder.defects):,} defects) in {time.monotonic() - started:,.0f} s"
    )
    print(f"manifest: {manifest.file}")
    return 0


# ---------------------------------------------------------------- report


def _report(args: argparse.Namespace) -> int:
    from generator.dbfacts import load_facts
    from generator.manifest import read_manifest
    from generator.report import build_report
    from generator.sources import load_env

    load_env()
    profile = load_profile(args.profile)
    report = build_report(profile, load_facts(args.as_of or _today()))
    print(report.render())
    ok = report.passed
    if args.manifest:
        end = next(e for e in read_manifest(args.manifest) if e["type"] == "end")
        mismatched = {t: (n, report.counts.get(t)) for t, n in end["counts"].items() if report.counts.get(t) != n}
        if mismatched:
            ok = False
            for table, (written, found) in mismatched.items():
                print(f"COUNT MISMATCH  {table}: manifest {written:,}, database {found:,}")
        else:
            print(f"Row counts match the manifest {args.manifest.name}.")
    if args.json:
        args.json.write_text(json.dumps(report.as_dict(), indent=2, default=str), encoding="utf-8")
    return 0 if ok else 1


# ---------------------------------------------------------------- inject-defects


def _inject(args: argparse.Namespace) -> int:
    from generator.legacy import LegacyWriter
    from generator.manifest import Manifest
    from generator.sources import load_env
    from generator.world import WorldBuilder

    load_env()
    profile = load_profile(args.profile)
    if args.rate is not None:
        profile = profile.with_defects({name: args.rate for name in LEGACY_DEFECTS})
    as_of = args.as_of or _today()
    now = datetime.now(UTC)
    stamp = now.replace(microsecond=now.microsecond // 1000 * 1000)  # millisecond precision, like the builder
    batch = args.batch if args.batch is not None else int(time.time())

    with LegacyWriter(stamp=stamp) as writer:
        manifest = Manifest(
            "inject-defects",
            path="legacy",
            profile=profile.name,
            seed=args.seed,
            batch=batch,
            as_of=as_of,
            customers=args.customers,
            defect_rates=profile.defects,
            import_time=stamp,
        )
        builder = WorldBuilder(profile, seed=args.seed, as_of=as_of, ids=writer.ids)
        writer.add_all(builder.bundles(args.customers, start=INJECT_INDEX_BASE + batch * args.customers))
        writer.commit()
        manifest.defects(builder.defects, path="legacy")
        for entity, ranges in writer.written_ranges().items():
            manifest.written(entity, ranges)
        manifest.close(writer.counts, defects=len(builder.defects))

    print(
        f"inject-defects: {', '.join(f'{t} {n:,}' for t, n in writer.counts.items())}, "
        f"{len(builder.defects):,} defects, stamped {stamp.isoformat()}"
    )
    print(f"manifest: {manifest.file}")
    return 0


# ---------------------------------------------------------------- simulate


def _simulate(args: argparse.Namespace) -> int:
    from generator.simulate import Simulator
    from generator.sources import load_env

    load_env()
    if args.duration is None and args.actions is None:
        print("simulate: running until Ctrl+C", file=sys.stderr)
    simulator = Simulator(
        load_profile(args.profile),
        seed=args.seed if args.seed is not None else int(time.time()),
        api_version=args.api_version,
    )
    stats = simulator.run(rate=args.rate, duration=args.duration, actions=args.actions)
    print(stats.render())
    return 0 if stats.unexpected == 0 else 1


# ---------------------------------------------------------------- calibrate


def _calibrate(args: argparse.Namespace) -> int:
    from generator.calibrate import ROOT, calibrate

    path = calibrate(args.dataset, force=args.force)
    print(f"profile: {path.relative_to(ROOT).as_posix()}")
    print("commit the profile, not the dataset (data/external/ is git-ignored).")
    return 0


if __name__ == "__main__":
    sys.exit(main())
