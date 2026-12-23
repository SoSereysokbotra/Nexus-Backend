"""Build Silver and Gold on the object store and again on HDFS with YARN, and compare (M7, ADR-027).

M7's first criterion: the same Gold pipelines run against HDFS with only a configuration change.
In its own Compose project, from empty volumes, the script:

1. seeds the sources and extracts Bronze into the object store, as the README quick start does;
2. builds Silver and Gold on the object store (Spark in local mode) and fingerprints every table
   (``scripts/lake_checksums.py``: row count and an order-independent content checksum);
3. starts the ``hadoop`` profile (HDFS, YARN and the HDFS lake's own metastore) and builds Silver
   and Gold again from the same Bronze, with only these settings changed:
   ``LAKE_ROOT_SILVER``, ``LAKE_ROOT_GOLD``, ``LAKE_ROOT_PLATFORM`` (HDFS paths),
   ``HIVE_METASTORE_URI`` (the HDFS lake's metastore) and ``SPARK_MASTER=yarn``. The jobs run
   with ``--full``, the usual rebuild flag: the batch history in ``platform_meta`` is shared, so
   an incremental build would find nothing new;
4. fingerprints the HDFS lake and fails unless every Silver and Gold table is equal.

    uv run scripts/run_hdfs.py                    # project edl-hdfs, removed at the end
    uv run scripts/run_hdfs.py --s3-port 19000    # when another program holds port 9000
    uv run scripts/run_hdfs.py --report out.json  # also write the comparison as JSON

The project and its volumes are removed at the end (``down -v``), so its name must start with
``edl-hdfs``. Memory is checked at every stage, as in ``scripts/run_e2e.py``, whose helpers this
script uses. Needs ``.env`` and the generated storage identities; the metastore configs are
generated here.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from datetime import UTC, datetime
from pathlib import Path

import run_e2e as e2e

PROJECT_PREFIX = "edl-hdfs"
PROFILES = ("lake", "apps", "sources", "catalog", "spark", "hadoop")
SPARK_PROFILES = ("spark", "catalog", "lake", "hadoop")
CATALOG_SERVICES = ("metastore-db", "hive-metastore")
HADOOP_SERVICES = ("namenode", "datanode", "resourcemanager", "nodemanager", "metastore-hdfs-db", "hive-metastore-hdfs")
LOCAL_ENV = {"SPARK_MASTER": "local[2]", "SPARK_DRIVER_MEMORY": "1g"}
# The configuration change: where Silver, Gold and the warehouse live, which metastore, and
# which cluster runs the executors (with an executor size that fits the NodeManager).
HDFS_ENV = {
    "SPARK_MASTER": "yarn",
    "SPARK_DRIVER_MEMORY": "768m",
    "SPARK_EXECUTOR_MEMORY": "640m",
    "LAKE_ROOT_SILVER": "hdfs://namenode:8020/silver",
    "LAKE_ROOT_GOLD": "hdfs://namenode:8020/gold",
    "LAKE_ROOT_PLATFORM": "hdfs://namenode:8020/platform",
    "HIVE_METASTORE_URI": "thrift://hive-metastore-hdfs:9083",
}
MARKER = "LAKE_CHECKSUMS "


class HdfsRun(e2e.Run):
    def compose(self, *args: str, profiles: tuple[str, ...] = PROFILES, check: bool = True, capture: bool = False):
        return super().compose(*args, profiles=profiles, check=check, capture=capture)

    def job(self, env: dict[str, str], script: str, *args: str, capture: bool = False):
        flags = [flag for name, value in env.items() for flag in ("-e", f"{name}={value}")]
        command = ("run", "--rm", "--no-deps", *flags, "spark", f"/opt/edl/{script}", *args)
        started = time.monotonic()
        result = self.compose(*command, profiles=SPARK_PROFILES, capture=capture)
        self.say(f"  {script} {' '.join(args)}: {time.monotonic() - started:.0f} s")
        return result

    def build(self, env: dict[str, str], as_of: str, *, full: bool) -> None:
        rebuild = ("--full",) if full else ()
        self.job(env, "scripts/init_iceberg.py")
        self.job(env, "processing/silver/build.py", "--tables", "all", *rebuild)
        self.job(env, "processing/silver/build.py", "--tables", "payments", *rebuild, "--allow-disabled")
        self.job(env, "processing/gold/build.py", "--dataset", "all", *rebuild, "--as-of", as_of)

    def checksums(self, env: dict[str, str]) -> dict[str, dict[str, object]]:
        result = self.job(env, "scripts/lake_checksums.py", capture=True)
        for line in result.stdout.splitlines():
            if line.startswith(MARKER):
                return json.loads(line[len(MARKER) :])
        raise e2e.E2EError(f"lake_checksums.py printed no {MARKER.strip()} line:\n{result.stdout[-3000:]}")


def build_bronze(run: HdfsRun) -> None:
    """Seed and extract into the object store, then stop what the builds do not need."""
    run.say("start the lake, the sources and the services")
    run.compose("up", "-d", "--build", "--wait", profiles=("lake", "apps"))
    run.host("scripts/init_object_store.py")
    run.host("-m", "ingestion.metadata", "migrate")
    run.memory("after start")
    run.say("seed the sources and extract to Bronze")
    run.host("-m", "generator", "seed", "--size", "small")
    run.host("scripts/drop_external_file.py")
    run.host("-m", "ingestion.external", "external.country_region")
    run.host("-m", "ingestion.extract", "--all")
    run.host("-m", "ingestion.extract", "payment.payments", "--allow-disabled")
    run.say("stop the services (Bronze has the data)")
    run.compose("stop", *e2e.APP_SERVICES)


def compare(s3: dict[str, dict[str, object]], hdfs: dict[str, dict[str, object]]) -> list[str]:
    problems = [f"{name}: only on the object store" for name in sorted(set(s3) - set(hdfs))]
    problems += [f"{name}: only on HDFS" for name in sorted(set(hdfs) - set(s3))]
    for name in sorted(set(s3) & set(hdfs)):
        if s3[name] != hdfs[name]:
            problems.append(f"{name}: object store {s3[name]}, HDFS {hdfs[name]}")
    return problems


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--project", default=PROJECT_PREFIX, help=f"Compose project; must start with {PROJECT_PREFIX}")
    parser.add_argument("--s3-port", type=int, help="host port for the object store, instead of S3_HOST_PORT")
    parser.add_argument("--keep", action="store_true", help="leave the project up at the end")
    parser.add_argument("--report", type=Path, help="write the comparison to this JSON file")
    parser.add_argument("--max-memory-gib", type=float, default=e2e.STOP_ABOVE_GIB)
    args = parser.parse_args()
    if not args.project.startswith(PROJECT_PREFIX):
        parser.error(f"--project must start with {PROJECT_PREFIX}: the run removes the project's volumes")

    as_of = datetime.now(UTC).date().isoformat()
    env = {**os.environ, "COMPOSE_PROJECT_NAME": args.project, "PYTHONUTF8": "1"}
    if args.s3_port:
        env["S3_HOST_PORT"] = str(args.s3_port)
        env["S3_ENDPOINT_HOST"] = f"http://127.0.0.1:{args.s3_port}"
    run = HdfsRun(args.project, env, args.max_memory_gib)

    e2e.check_start(run)  # before the try: a refused start must not remove anything
    code = 1
    try:
        run.host("scripts/init_metastore_config.py")
        build_bronze(run)

        run.say(f"object store: build Silver and Gold (Spark local, as of {as_of})")
        run.compose("up", "-d", "--build", "--wait", *CATALOG_SERVICES)
        run.compose("build", "spark", profiles=("spark",))
        run.build(LOCAL_ENV, as_of, full=False)
        on_s3 = run.checksums(LOCAL_ENV)
        run.memory("after the object-store lake")
        run.compose("stop", *CATALOG_SERVICES)

        run.say("HDFS: start HDFS, YARN and the HDFS lake's metastore")
        run.compose("up", "-d", "--build", "--wait", *HADOOP_SERVICES)
        run.memory("after Hadoop")
        run.say("HDFS: build Silver and Gold again from the same Bronze (Spark on YARN)")
        run.build(HDFS_ENV, as_of, full=True)
        run.memory("after the HDFS lake")
        on_hdfs = run.checksums(HDFS_ENV)

        problems = compare(on_s3, on_hdfs)
        for name in sorted(on_s3):
            mark = "different" if any(p.startswith(f"{name}:") for p in problems) else "equal"
            run.say(f"  {name}: {on_s3[name]['rows']} rows, {mark}")
        if args.report:
            report = {"as_of": as_of, "object_store": on_s3, "hdfs": on_hdfs, "problems": problems}
            args.report.write_text(json.dumps(report, indent=2, sort_keys=True), encoding="utf-8")
        if problems:
            raise e2e.E2EError("the HDFS lake differs:\n  " + "\n  ".join(problems))
        run.say(f"all {len(on_s3)} Silver and Gold tables are equal on HDFS and on the object store")
        code = 0
    except e2e.E2EError as error:
        run.say(f"FAILED: {error}")
        run.compose("ps", "-a", check=False)
    finally:
        if args.keep:
            run.say(f"left {args.project} up (--keep)")
        else:
            run.say(f"remove {args.project} and its volumes")
            run.compose("down", "-v", check=False)
    run.say("PASSED" if code == 0 else "FAILED")
    return code


if __name__ == "__main__":
    sys.exit(main())
