"""Runs the Pandas-vs-Spark benchmark and writes its results to ``benchmarks/results/``.

    uv run python -m benchmarks.run --scales 1m 10m --repeat 3

Needs the ``lake`` and ``spark`` profiles up and the inputs written by ``make_data.py``.
Each run is a fresh container, so its cgroup ``memory.peak`` is that run's peak:

- **pandas**: ``python -m benchmarks.pandas_job`` in the ``edl/spark:dev`` image, limited to
  the same budget as the Spark side (2 CPUs, 4 GiB, no swap).
- **spark**: ``spark_job.py`` through ``docker compose run spark`` on the standalone cluster.
  The worker is restarted first, so its ``memory.peak`` covers this run's executor only
  (plus the idle worker daemon, ≈ 0.26 GiB); the driver reports its own container's peak.

After the runs, the two engines' outputs are compared row by row for each scale.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import statistics
import subprocess
import time
import urllib.request
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pyarrow.parquet as pq
from dotenv import load_dotenv

from benchmarks import common

ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "benchmarks" / "results"
PROJECT = "edl"
IMAGE = "edl/spark:dev"
PANDAS_LIMITS = ["--cpus", "2", "--memory", "4g", "--memory-swap", "4g"]
S3_ENV = ("S3_ENDPOINT", "S3_REGION", "S3_ACCESS_KEY_SPARK_BATCH", "S3_SECRET_KEY_SPARK_BATCH", "BUCKET_PLATFORM")


def sh(*args: str, timeout: int = 3600) -> str:
    done = subprocess.run(args, capture_output=True, text=True, encoding="utf-8", errors="replace", timeout=timeout)
    if done.returncode != 0:
        raise RuntimeError(
            f"{' '.join(args[:6])}... exited {done.returncode}:\n{done.stdout[-3000:]}{done.stderr[-3000:]}"
        )
    return done.stdout + done.stderr


def report_line(output: str) -> dict:
    match = re.search(r"^BENCHMARK (\{.*\})$", output, re.MULTILINE)
    if not match:
        raise RuntimeError(f"no BENCHMARK line in the job's output:\n{output[-3000:]}")
    return json.loads(match.group(1))


def worker() -> str:
    return sh("docker", "compose", "--profile", "spark", "ps", "-q", "spark-worker").strip()


def master_state() -> dict:
    port = os.environ.get("SPARK_MASTER_UI_HOST_PORT", "8090")
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/json/", timeout=5) as response:
        return json.load(response)


def restart_worker() -> None:
    """A fresh worker container: its memory.peak then covers one run (cgroup v2 cannot reset it).

    The master keeps the workers it has seen, in no particular order; the restart is done when a
    worker it had not seen before is the only one alive.
    """
    known = {w["id"] for w in master_state()["workers"]}
    sh("docker", "restart", worker())
    deadline = time.monotonic() + 180
    while time.monotonic() < deadline:
        try:
            state = master_state()
            alive = [w["id"] for w in state["workers"] if w["state"] == "ALIVE"]
            if len(alive) == 1 and alive[0] not in known:
                return
        except OSError:
            pass
        time.sleep(2)
    raise RuntimeError("no new Spark worker registered alone with the master in 180 s")


def run_spark(scale: str, join: str = "auto") -> dict:
    restart_worker()
    started = time.monotonic()
    output = sh(
        "docker",
        "compose",
        "--profile",
        "spark",
        "run",
        "--rm",
        "spark",
        "/opt/edl/benchmarks/spark_job.py",
        "--scale",
        scale,
        "--join",
        join,
    )
    wall = time.monotonic() - started
    result = report_line(output)
    result["wall_seconds"] = round(wall, 2)
    result["worker_peak_bytes"] = int(sh("docker", "exec", worker(), "cat", "/sys/fs/cgroup/memory.peak").strip())
    result["peak_bytes"] = result["worker_peak_bytes"] + (result["driver_peak_bytes"] or 0)
    return result


def run_pandas(scale: str) -> dict:
    env = [arg for name in S3_ENV for arg in ("-e", f"{name}={os.environ[name]}")]
    started = time.monotonic()
    output = sh(
        "docker", "run", "--rm", "--network", f"{PROJECT}_default", *PANDAS_LIMITS, *env,
        "-e", "PYTHONPATH=/opt/edl", "-v", f"{ROOT}:/opt/edl:ro", "-w", "/opt/edl",
        "--entrypoint", "/opt/edl-venv/bin/python", IMAGE, "-m", "benchmarks.pandas_job", "--scale", scale,
    )  # fmt: skip
    wall = time.monotonic() - started
    result = report_line(output)
    result["wall_seconds"] = round(wall, 2)
    result["peak_bytes"] = result["container_peak_bytes"]
    return result


def normalized(engine: str, scale: str, name: str, s3) -> list[tuple]:
    """An output's rows, sorted, with money as Decimal (Pandas writes integer cents)."""
    rows = pq.read_table(common.out_path(engine, scale, name), filesystem=s3).to_pylist()
    money = {"gross", "refunds", "net", "amount", "lifetime_paid", "outstanding", "overdue"}
    out = []
    for row in rows:
        values = []
        for key in sorted(row):
            value = row[key]
            if key in money and engine == "pandas":
                value = Decimal(value) / 100
            if key in money:
                value = Decimal(value).quantize(Decimal("0.01"))
            if isinstance(value, datetime):  # Spark writes INT96 (naive UTC), Pandas tz-aware UTC
                value = value.astimezone(UTC).replace(tzinfo=None) if value.tzinfo else value
                value = value.date() if key == "month" else value
            values.append(value)
        out.append(tuple(values))
    return sorted(out, key=repr)


def compare(scale: str, s3) -> dict:
    checked = {}
    for name in common.OUTPUTS:
        spark, pandas = normalized("spark", scale, name, s3), normalized("pandas", scale, name, s3)
        if spark != pandas:
            first = (
                next((a, b) for a, b in zip(spark, pandas, strict=False) if a != b)
                if len(spark) == len(pandas)
                else None
            )
            raise RuntimeError(
                f"{scale} {name}: Spark {len(spark)} rows, Pandas {len(pandas)}; first difference {first}"
            )
        checked[name] = len(spark)
    return checked


def environment() -> dict:
    info = json.loads(sh("docker", "info", "--format", "{{json .}}"))
    cpu = sh("docker", "exec", worker(), "sh", "-c", "grep -m1 'model name' /proc/cpuinfo").split(":", 1)[-1].strip()
    return {
        "host": {"os": platform.platform(), "cpu": cpu, "machine": platform.machine()},
        "docker": {
            "server_version": info.get("ServerVersion"),
            "kernel": info.get("KernelVersion"),
            "vm_cpus": info.get("NCPU"),
            "vm_memory_bytes": info.get("MemTotal"),
        },
        "pandas_limits": " ".join(PANDAS_LIMITS),
        "spark_cluster": {
            name: os.environ.get(name)
            for name in ("SPARK_WORKER_CORES", "SPARK_WORKER_MEMORY", "SPARK_DRIVER_MEMORY", "SPARK_EXECUTOR_MEMORY")
        },
    }


def summary(runs: list[dict]) -> dict:
    def median(key: str) -> float:
        return round(statistics.median(r[key] for r in runs), 2)

    return {
        "runs": len(runs),
        "median_wall_seconds": median("wall_seconds"),
        "median_work_seconds": median("work_seconds"),
        "max_peak_gib": round(max(r["peak_bytes"] for r in runs) / 2**30, 2),
    }


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--scales", nargs="+", choices=common.SCALES, default=["1m", "10m"])
    parser.add_argument("--engines", nargs="+", choices=("pandas", "spark"), default=["pandas", "spark"])
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--join", choices=("auto", "broadcast", "merge"), default="auto", help="Spark's revenue join")
    args = parser.parse_args()
    load_dotenv(ROOT / ".env")
    s3 = common.s3_filesystem(os.environ["S3_ENDPOINT_HOST"])

    results: dict = {
        "started_at": datetime.now(UTC).isoformat(timespec="seconds"),
        "spark_join": args.join,
        "environment": environment(),
    }
    for scale in args.scales:
        with s3.open_input_stream(f"{common.bucket()}/{common.PREFIX}/data/{scale}/_meta.json") as f:
            results.setdefault("data", {})[scale] = json.loads(f.read())
        for engine in args.engines:
            runs = []
            for i in range(1, args.repeat + 1):
                run = run_spark(scale, args.join) if engine == "spark" else run_pandas(scale)
                runs.append(run)
                print(f"{scale} {engine} run {i}: wall {run['wall_seconds']} s, work {run['work_seconds']} s,"
                      f" peak {run['peak_bytes'] / 2**30:.2f} GiB", flush=True)  # fmt: skip
            results.setdefault("results", {}).setdefault(scale, {})[engine] = {"summary": summary(runs), "runs": runs}
        if set(args.engines) == {"pandas", "spark"}:
            results.setdefault("outputs_match", {})[scale] = compare(scale, s3)
            print(f"{scale}: Spark and Pandas outputs match {results['outputs_match'][scale]}", flush=True)

    RESULTS.mkdir(exist_ok=True)
    path = (
        RESULTS
        / f"{datetime.now(UTC):%Y%m%dT%H%M%SZ}-{'-'.join(args.scales)}-{'-'.join(args.engines)}-{args.join}.json"
    )
    path.write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    print(f"results: {path.relative_to(ROOT)}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
