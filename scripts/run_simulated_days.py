"""Run the complete daily flow for consecutive simulated days, unattended (spec §18 M5).

    uv run python scripts/run_simulated_days.py --first-day 2026-12-11 --days 3

This script only plays the clock and the customers. Airflow's scheduler runs every pipeline
task, with its own retries, asset triggers and gates. For each day, in order:

1. live traffic goes through the service APIs; Kafka keeps the change events until the two
   streams start and drain them, and ``streaming_healthcheck`` runs;
2. the ingestion DAGs run for the day's 00:00 and 01:00 ticks; their Bronze assets trigger
   ``build_silver``;
3. ``publish_gold`` runs for the day's 02:00 tick, as of that day, and reconciles Gold with the
   sources; ``lake_maintenance`` runs for its 04:00 tick.

The runs are created by ``airflow backfill create``, so their logical dates come from each DAG's
own schedule. Airflow refuses future logical dates, so the days must be in the past. Only the
logical date and the Gold as-of date are simulated: the source systems keep the real clock.

The reference laptop's Docker VM has 6 GiB, which does not hold the services, the streams, Spark
and Trino at once (§15.2). The script therefore runs only the containers each step needs.
Containers must exist already (``docker compose up`` creates them); this script only starts and
stops them.

Each scheduled DAG is unpaused only for its own step. Otherwise the real clock would add its
hourly runs in the middle of a simulated day, on top of the memory that day already uses.

Any failed run, unprocessed batch or wrong as-of date stops the script with exit code 1. The
evidence (run ids, batch ids, snapshot ids, checksums) is written as JSON after every step.
"""

from __future__ import annotations

import argparse
import json
import subprocess
import sys
import time
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any

import trino
from gold_checksum import GOLD_TABLES, checksum

REPO_ROOT = Path(__file__).resolve().parents[1]
PROJECT = "edl"
ALWAYS_ON = ("kafka", "kafka-connect")
CLAIMS_API = ("claims-service",)  # serves both the traffic and the claims extraction
SERVICES = ("customer-service", "policy-service", "payment-service")
STREAMS = ("stream-payments-cdc", "stream-policy-events")
SPARK = ("spark-master", "spark-worker", "spark-runner")
QUERY = ("trino",)
INGEST_DAGS = ("ingest_crm_customers", "ingest_policy_policies", "ingest_claims", "ingest_external_files")
DAILY_DAGS = (*INGEST_DAGS, "build_silver", "publish_gold", "lake_maintenance")
DONE = {"success", "failed"}


class FlowError(RuntimeError):
    """The daily flow did not complete; the message says which part."""


def log(message: str) -> None:
    print(f"{datetime.now(UTC):%H:%M:%S} {message}", flush=True)


def run(*command: str, timeout: int = 300) -> str:
    result = subprocess.run(command, cwd=REPO_ROOT, capture_output=True, text=True, timeout=timeout)
    if result.returncode != 0:
        raise FlowError(f"{' '.join(command[:6])} ... exited {result.returncode}: {result.stderr[-800:]}")
    return result.stdout


def container(service: str) -> str:
    return f"{PROJECT}-{service}-1"


def airflow(*args: str) -> str:
    return run("docker", "exec", container("airflow"), "airflow", *args)


def rows(service: str, user: str, database: str, sql: str) -> list[dict[str, Any]]:
    """Read-only query against a platform database, as JSON rows."""
    wrapped = f"SELECT coalesce(json_agg(t), '[]') FROM ({sql}) t"
    out = run("docker", "exec", container(service), "psql", "-U", user, "-d", database, "-AtX", "-c", wrapped)
    return json.loads(out)


def airflow_rows(sql: str) -> list[dict[str, Any]]:
    return rows("airflow-db", "airflow", "airflow", sql)


def platform_rows(sql: str) -> list[dict[str, Any]]:
    return rows("platform-meta-db", "postgres", "platform_meta", sql)


def start(*services: str) -> None:
    run("docker", "start", *map(container, services))
    deadline = time.monotonic() + 300
    waiting = list(services)
    while waiting:
        template = "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}"
        waiting = [
            service
            for service in waiting
            if run("docker", "inspect", container(service), "--format", template).strip() not in ("healthy", "running")
        ]
        if waiting and time.monotonic() > deadline:
            raise FlowError(f"not healthy after 300 s: {', '.join(waiting)}")
        time.sleep(3 if waiting else 0)


def stop(*services: str) -> None:
    run("docker", "stop", *map(container, services))


def wait_for(what: str, done, *, timeout: int) -> Any:
    deadline = time.monotonic() + timeout
    while True:
        result = done()
        if result:
            return result
        if time.monotonic() > deadline:
            raise FlowError(f"timed out after {timeout} s waiting for {what}")
        time.sleep(5)


def active_runs(*dag_ids: str) -> list[dict[str, Any]]:
    names = ", ".join(f"'{name}'" for name in dag_ids)
    return airflow_rows(
        f"SELECT dag_id, run_id FROM dag_run WHERE state IN ('queued', 'running') AND dag_id IN ({names})"
    )


def settle(*dag_ids: str, timeout: int = 2400) -> None:
    """Wait until none of the DAGs has an active run."""
    wait_for(f"{', '.join(dag_ids)} to settle", lambda: not active_runs(*dag_ids), timeout=timeout)


def day_runs(dag_id: str, day: date) -> list[dict[str, Any]]:
    return airflow_rows(
        "SELECT dag_id, run_id, run_type, state, logical_date, start_date, end_date FROM dag_run"
        f" WHERE dag_id = '{dag_id}' AND run_type = 'backfill' AND logical_date >= '{day}T00:00:00Z'"
        f" AND logical_date < '{day + timedelta(days=1)}T00:00:00Z' ORDER BY logical_date"
    )


def unpause(*dag_ids: str) -> None:
    for dag_id in dag_ids:
        airflow("dags", "unpause", "-y", dag_id)


def pause(*dag_ids: str) -> None:
    """Let the DAGs finish what the real clock started, then stop them from starting more."""
    settle(*dag_ids)
    for dag_id in dag_ids:
        airflow("dags", "pause", "-y", dag_id)


def schedule(dag_id: str, start_at: str, end_at: str) -> None:
    """Have the scheduler run a DAG for every tick of its schedule in the range, one at a time."""
    airflow(
        *("backfill", "create", "--dag-id", dag_id, "--from-date", start_at, "--to-date", end_at),
        *("--max-active-runs", "1"),
    )


def finished(dag_id: str, day: date, expected: int, *, timeout: int) -> list[dict[str, Any]]:
    def check() -> list[dict[str, Any]] | None:
        found = day_runs(dag_id, day)
        return found if len(found) == expected and all(r["state"] in DONE for r in found) else None

    found = wait_for(f"{dag_id} on {day}", check, timeout=timeout)
    failed = [r["run_id"] for r in found if r["state"] != "success"]
    if failed:
        raise FlowError(f"{dag_id} failed on {day}: {', '.join(failed)}")
    log(f"  {dag_id}: {len(found)} run(s) succeeded")
    return found


def pending_batches() -> list[dict[str, Any]]:
    """Committed Bronze batches with rows that no Silver run has loaded."""
    return platform_rows(
        "SELECT b.source_system || '.' || b.source_entity AS entity, b.batch_id, b.row_count FROM batch_runs b"
        " WHERE b.status = 'COMMITTED' AND b.row_count > 0 AND b.source_system <> 'payment' AND NOT EXISTS"
        " (SELECT 1 FROM silver_batches s WHERE s.batch_id = b.batch_id)"
    )


def silver_caught_up() -> bool:
    queued = airflow_rows("SELECT target_dag_id FROM asset_dag_run_queue WHERE target_dag_id = 'build_silver'")
    return not queued and not active_runs("build_silver")


def streams_drained() -> dict[str, Any] | None:
    """The health report once both streams are healthy with no lag, else None."""
    command = ["docker", "exec", container("airflow"), "python", "-m", "orchestration.healthcheck", "--no-restart"]
    try:
        result = subprocess.run(command, capture_output=True, text=True, timeout=120)
    except subprocess.TimeoutExpired:  # both streams are starting up; ask again
        return None
    if result.returncode != 0:
        return None
    report = json.loads(result.stdout.strip().splitlines()[-1])
    return report if all(s["lag"] == 0 for s in report["streams"]) else None


def gold_state(day: date) -> dict[str, Any]:
    """Each Gold table's current snapshot, as-of date and checksum; they must answer for ``day``."""
    conn = trino.dbapi.connect(host="127.0.0.1", port=8085, user="edl-simulated-days", catalog="lake")
    state: dict[str, Any] = {}
    try:
        cursor = conn.cursor()
        for table in GOLD_TABLES:
            cursor.execute(
                "SELECT snapshot_id, committed_at, element_at(summary, 'edl.as-of-date')"
                f' FROM gold."{table}$snapshots" ORDER BY committed_at DESC LIMIT 1'
            )
            snapshot_id, committed_at, as_of = cursor.fetchall()[0]
            if as_of != day.isoformat():
                raise FlowError(f"gold.{table} answers for {as_of}, expected {day}")
            content = checksum(conn, table)
            state[table] = {
                "snapshot_id": str(snapshot_id),
                "committed_at": str(committed_at),
                "as_of_date": as_of,
                "rows": content["rows"],
                "sha256": content["sha256"],
            }
        cursor.execute(f"SELECT count(*) FROM gold.payment_delinquency WHERE as_of_date = DATE '{day}'")
        state["payment_delinquency"]["rows_for_day"] = cursor.fetchall()[0][0]
    finally:
        conn.close()
    return state


def reconciliation_result(run_id: str) -> str:
    """The pytest summary line in the task log, so a green task can be checked for skipped tests."""
    folder = f"/opt/airflow/logs/dag_id=publish_gold/run_id={run_id}/task_id=reconciliation_checks"
    out = run("docker", "exec", container("airflow"), "bash", "-c", f"cat '{folder}'/*.log")
    summaries = [line for line in out.splitlines() if " passed" in line and " in " in line]
    if not summaries or "skipped" in summaries[-1] or "failed" in summaries[-1]:
        raise FlowError(f"reconciliation did not pass in {run_id}: {summaries[-1:] or 'no summary'}")
    return str(json.loads(summaries[-1])["event"]).strip()


def simulate_day(day: date, *, actions: int, evidence: dict[str, Any]) -> None:
    began = datetime.now(UTC)
    evidence.update({"day": day.isoformat(), "started_at": began.isoformat(), "runs": {}})
    since = f"'{began.isoformat()}'"

    log(f"{day}: traffic")
    stop(*SPARK, *QUERY)
    start(*SERVICES, *CLAIMS_API)
    seed = day.strftime("%Y%m%d")
    traffic = run(
        *(sys.executable, "-m", "generator", "simulate", "--actions", str(actions), "--rate", "4", "--seed", seed),
        timeout=900,
    )
    evidence["traffic"] = traffic.strip().splitlines()
    stop(*SERVICES, *CLAIMS_API)
    start(*STREAMS)
    evidence["streams"] = wait_for("the streams to drain", streams_drained, timeout=600)["streams"]
    unpause("streaming_healthcheck")
    schedule("streaming_healthcheck", f"{day}T00:00:00Z", f"{day}T00:00:00Z")
    evidence["runs"]["streaming_healthcheck"] = finished("streaming_healthcheck", day, 1, timeout=600)
    pause("streaming_healthcheck")  # its restarts would undo the next step

    log(f"{day}: ingestion and Silver")
    stop(*STREAMS)
    start(*CLAIMS_API, *SPARK)
    unpause(*INGEST_DAGS)
    for dag_id in INGEST_DAGS:
        end = "00:00:00" if dag_id == "ingest_external_files" else "01:00:00"
        schedule(dag_id, f"{day}T00:00:00Z", f"{day}T{end}Z")
    for dag_id in INGEST_DAGS:
        expected = 1 if dag_id == "ingest_external_files" else 2
        evidence["runs"][dag_id] = finished(dag_id, day, expected, timeout=1800)
    pause(*INGEST_DAGS)
    wait_for("build_silver to process every batch", silver_caught_up, timeout=2400)
    if left := pending_batches():
        raise FlowError(f"build_silver left batches unprocessed: {left}")
    evidence["runs"]["build_silver"] = airflow_rows(
        "SELECT dag_id, run_id, run_type, state, start_date, end_date FROM dag_run"
        f" WHERE dag_id = 'build_silver' AND start_date >= {since} ORDER BY start_date"
    )
    if any(r["state"] != "success" for r in evidence["runs"]["build_silver"]) or not evidence["runs"]["build_silver"]:
        raise FlowError(f"build_silver did not succeed: {evidence['runs']['build_silver']}")
    log(f"  build_silver: {len(evidence['runs']['build_silver'])} asset-triggered run(s) succeeded")
    evidence["batches"] = platform_rows(
        "SELECT source_system || '.' || source_entity AS entity, batch_id, status, row_count, pipeline_run_id"
        f" FROM batch_runs WHERE started_at >= {since} ORDER BY started_at"
    )
    evidence["silver_runs"] = platform_rows(
        "SELECT entity, run_id, status, rows_upserted, rows_quarantined"
        f" FROM silver_runs WHERE started_at >= {since} ORDER BY started_at"
    )

    log(f"{day}: Gold and maintenance")
    stop(*CLAIMS_API)
    start(*QUERY)
    unpause("publish_gold")
    schedule("publish_gold", f"{day}T00:00:00Z", f"{day}T23:59:00Z")
    publish = finished("publish_gold", day, 1, timeout=3600)
    evidence["runs"]["publish_gold"] = publish
    evidence["reconciliation"] = reconciliation_result(publish[0]["run_id"])
    evidence["gold"] = gold_state(day)
    log(f"  reconciliation: {evidence['reconciliation']}")
    pause("publish_gold")
    stop(*QUERY)
    unpause("lake_maintenance")
    schedule("lake_maintenance", f"{day}T00:00:00Z", f"{day}T23:59:00Z")
    evidence["runs"]["lake_maintenance"] = finished("lake_maintenance", day, 1, timeout=1800)
    pause("lake_maintenance")
    evidence["task_attempts"] = airflow_rows(
        "SELECT ti.dag_id, ti.task_id, ti.state, max(ti.try_number) AS tries FROM task_instance ti"
        " JOIN dag_run dr ON dr.dag_id = ti.dag_id AND dr.run_id = ti.run_id"
        f" WHERE dr.start_date >= {since} GROUP BY 1, 2, 3 ORDER BY 1, 2"
    )
    evidence["finished_at"] = datetime.now(UTC).isoformat()
    evidence["status"] = "SUCCESS"


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="run_simulated_days", description=__doc__.split("\n\n")[0])
    parser.add_argument("--first-day", type=date.fromisoformat, required=True, help="first logical day (in the past)")
    parser.add_argument("--days", type=int, default=3)
    parser.add_argument("--actions", type=int, default=120, help="business actions per day through the APIs")
    parser.add_argument("--evidence", type=Path, default=REPO_ROOT / "data" / "generator" / "simulated-days.json")
    args = parser.parse_args(argv)
    days = [args.first_day + timedelta(days=i) for i in range(args.days)]
    if days[-1] >= datetime.now(UTC).date():
        parser.error("every simulated day must be in the past: Airflow refuses future logical dates")
    if clash := [f"{d} {dag}" for d in days for dag in DAILY_DAGS if day_runs(dag, d)]:
        parser.error(f"these days already have runs: {', '.join(clash)}")

    record: dict[str, Any] = {"command": sys.argv, "started_at": datetime.now(UTC).isoformat(), "days": []}

    def save() -> None:
        args.evidence.parent.mkdir(parents=True, exist_ok=True)
        args.evidence.write_text(json.dumps(record, indent=2, default=str) + "\n", encoding="utf-8")

    try:
        stop(*SERVICES, *STREAMS)
        start(*ALWAYS_ON, *CLAIMS_API, *SPARK, *QUERY)
        # Unpausing starts the latest scheduled run of each DAG, as on any other day. Let those
        # finish first, in dependency order, so they do not overlap with the simulated ones.
        log("unpausing the DAGs; their current scheduled runs go first")
        for group in (INGEST_DAGS, ("build_silver",), ("publish_gold",), ("lake_maintenance",)):
            unpause(*group)
            time.sleep(30)
            settle(*DAILY_DAGS)
            if group != ("build_silver",):  # asset-triggered: no real-clock schedule to keep out
                pause(*group)
        for day in days:
            record["days"].append({})
            try:
                simulate_day(day, actions=args.actions, evidence=record["days"][-1])
            finally:
                save()
        record["status"] = "SUCCESS"
    except (FlowError, subprocess.SubprocessError, trino.exceptions.Error) as err:
        record["status"], record["error"] = "FAILED", f"{type(err).__name__}: {err}"
        log(f"FAILED: {err}")
    finally:
        record["finished_at"] = datetime.now(UTC).isoformat()
        save()
        try:
            for dag_id in (*DAILY_DAGS, "streaming_healthcheck"):
                airflow("dags", "pause", "-y", dag_id)
        except (FlowError, subprocess.SubprocessError) as err:  # for example Docker itself is down
            log(f"could not pause the DAGs, pause them by hand: {err}")
    log(f"{record['status']}: evidence in {args.evidence}")
    return 0 if record["status"] == "SUCCESS" else 1


if __name__ == "__main__":
    sys.exit(main())
