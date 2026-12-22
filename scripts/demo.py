"""The M6 demo (spec §18, ``docs/runbooks/demo.md``): one live CDC event from Postgres to Gold,
then a crash of the stream and its recovery, in under 10 minutes.

    uv run scripts/demo.py prepare     # before the audience: a fresh lake with the stream running
    uv run scripts/demo.py run         # the demo; add --pause to wait for Enter between acts
    uv run scripts/demo.py down        # remove the demo project and its volumes

Everything runs in its own Compose project, ``edl-demo``; the everyday ``edl`` project is never
touched. ``prepare`` refuses to start if the project already has containers or a host port it
needs is taken (add ``--s3-port 19000`` when another program holds port 9000, and pass the same
flag to ``run``). Every Spark job runs in local mode in a throwaway container, so the demo fits
in a 6 GiB Docker VM; the script stops if the project uses more than 5.5 GiB.

What ``run`` shows:

1. A PENDING payment in Postgres, in Silver and in Gold (``gold.monthly_revenue_v2``).
2. The payment is completed through the Payment service API: one committed row change.
3. Debezium and Kafka carry the change; the Spark stream merges it into ``silver.payments``.
4. The Gold build adds exactly that payment to this month's revenue.
5. The stream is killed (F4). A second payment is completed; the change waits in Kafka.
6. The stream is restarted as ``rb-streaming-restart.md`` says. It resumes from its checkpoint:
   the second payment reaches Silver once, with no loss and no duplicate.
7. Gold again: both payments are in this month's revenue.
"""

from __future__ import annotations

import argparse
import json
import os
import socket
import subprocess
import sys
import time
from collections.abc import Callable
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import httpx
import psycopg
import trino
from dotenv import load_dotenv

REPO_ROOT = Path(__file__).resolve().parents[1]
load_dotenv(REPO_ROOT / ".env")

PROJECT = "edl-demo"
PROFILES = ("lake", "sources", "apps", "catalog", "spark", "query", "streaming", "streaming-jobs")
SPARK_PROFILES = ("spark", "catalog", "lake")
SEED_ONLY = ("customer-service", "policy-service", "claims-service", "crm-db", "claims-db")
CATALOG = ("metastore-db", "hive-metastore")
STREAMING = ("kafka", "kafka-connect")
STREAM = "stream-payments-cdc"
TOPIC = "nexus.payment_db.public.payments"
# A throwaway Spark container in local mode: no cluster, no dependent services started.
SPARK_RUN = ("run", "--rm", "--no-deps", "-e", "SPARK_MASTER=local[2]", "-e", "SPARK_DRIVER_MEMORY=1g")
STOP_ABOVE_GIB = 5.5
REVENUE = "gold.monthly_revenue_v2"


class DemoError(RuntimeError):
    pass


# ------------------------------------------------------------------ plumbing


class Demo:
    def __init__(self, s3_port: int | None, pause: bool = False) -> None:
        self.env = {**os.environ, "COMPOSE_PROJECT_NAME": PROJECT, "PYTHONUTF8": "1"}
        if s3_port:
            self.env["S3_HOST_PORT"] = str(s3_port)
            self.env["S3_ENDPOINT_HOST"] = f"http://127.0.0.1:{s3_port}"
        self.pause = pause
        self.started = time.monotonic()
        self.record: dict[str, Any] = {}

    # ---- output

    def say(self, message: str) -> None:
        elapsed = time.monotonic() - self.started
        print(f"[{int(elapsed // 60):02d}:{int(elapsed % 60):02d}] {message}", flush=True)

    def act(self, number: int, title: str, why: str) -> None:
        if self.pause:
            input(f"\n--- press Enter for act {number}: {title} ")
        print(f"\n=== Act {number}: {title}\n    {why}", flush=True)

    # ---- commands

    def compose(self, *args: str, profiles: tuple[str, ...] = PROFILES, capture: bool = False, check: bool = True):
        flags = [arg for name in profiles for arg in ("--profile", name)]
        command = ["docker", "compose", "-p", PROJECT, *flags, *args]
        result = subprocess.run(
            command,
            cwd=REPO_ROOT,
            env=self.env,
            text=True,
            encoding="utf-8",
            errors="replace",
            capture_output=capture,
            check=False,
        )
        if check and result.returncode != 0:
            detail = f"\n{result.stdout[-2000:]}\n{result.stderr[-2000:]}" if capture else ""
            raise DemoError(f"failed ({result.returncode}): {' '.join(command)}{detail}")
        return result

    def host(self, *args: str) -> None:
        if subprocess.run([sys.executable, *args], cwd=REPO_ROOT, env=self.env, check=False).returncode != 0:
            raise DemoError(f"failed: {' '.join(args)}")

    def spark(self, script: str, *args: str, role: str = "BATCH", quiet: bool = False) -> str:
        result = self.compose(
            *SPARK_RUN,
            "-e",
            f"SPARK_STORAGE_ROLE={role}",
            "spark",
            f"/opt/edl/{script}",
            *args,
            profiles=SPARK_PROFILES,
            capture=quiet,
        )
        return (result.stdout or "") if quiet else ""

    def container(self, service: str, *, running_only: bool = False) -> str | None:
        args = ("ps", "-q", service) if running_only else ("ps", "-a", "-q", service)
        ids = self.compose(*args, capture=True).stdout.split()
        return ids[0] if ids else None

    def memory(self, stage: str) -> float:
        ids = self.compose("ps", "-q", capture=True).stdout.split()
        if not ids:
            return 0.0
        stats = subprocess.run(
            ["docker", "stats", "--no-stream", "--format", "{{.MemUsage}}", *ids],
            capture_output=True,
            text=True,
            check=False,
        )
        total = sum(parse_size(line.split("/")[0]) for line in stats.stdout.splitlines() if "/" in line) / 1024**3
        self.say(f"memory {stage}: {total:.2f} GiB in {PROJECT} (stop above {STOP_ABOVE_GIB} GiB)")
        if total > STOP_ABOVE_GIB:
            raise DemoError(f"{PROJECT} uses {total:.2f} GiB, above {STOP_ABOVE_GIB} GiB")
        return total

    # ---- the systems the demo looks at

    def trino(self) -> trino.dbapi.Connection:
        return trino.dbapi.connect(
            host="127.0.0.1", port=int(self.env.get("TRINO_HOST_PORT") or 8085), user="edl-demo", catalog="lake"
        )

    def lake(self, sql: str, *params: object) -> list[tuple]:
        conn = self.trino()
        try:
            cursor = conn.cursor()
            cursor.execute(sql, list(params) if params else None)
            return cursor.fetchall()
        finally:
            conn.close()

    def payment_db(self) -> psycopg.Connection:
        return psycopg.connect(
            host="127.0.0.1",
            port=int(self.env.get("PAYMENT_DB_HOST_PORT") or 5435),
            dbname="payment_db",
            user="payment_app",
            password=self.env["PAYMENT_DB_APP_PASSWORD"],
            autocommit=True,
            connect_timeout=5,
        )

    def source_payment(self, payment_id: int) -> tuple:
        with self.payment_db() as conn:
            row = conn.execute(
                "SELECT status, amount, payment_date, updated_at FROM payments WHERE payment_id = %s", (payment_id,)
            ).fetchone()
        if row is None:
            raise DemoError(f"payment {payment_id} is not in payment_db")
        return row

    def complete(self, payment_id: int) -> dict[str, Any]:
        url = f"http://127.0.0.1:{self.env.get('PAYMENT_SERVICE_HOST_PORT') or 8083}/v1/payments/{payment_id}/complete"
        response = httpx.post(
            url,
            json={"method": "CARD"},
            headers={"Authorization": f"ApiKey {self.env['SIMULATOR_API_KEY']}"},
            timeout=15,
        )
        if response.status_code != 200:
            raise DemoError(f"POST {url}: {response.status_code} {response.text[:300]}")
        return response.json()

    def silver_payment(self, payment_id: int) -> tuple | None:
        rows = self.lake(
            "SELECT status, amount, payment_date, _source_version FROM silver.payments WHERE payment_id = ?",
            payment_id,
        )
        return rows[0] if rows else None

    def silver_rows(self, payment_id: int) -> int:
        return self.lake("SELECT count(*) FROM silver.payments WHERE payment_id = ?", payment_id)[0][0]

    def bronze_events(self, payment_id: int) -> list[tuple]:
        return self.lake(
            "SELECT _op, status, _source_version, _kafka_partition, _kafka_offset FROM bronze.payments_cdc "
            "WHERE payment_id = ? ORDER BY _source_version",
            payment_id,
        )

    def revenue(self, month: str, policy_type: str) -> tuple[int, Decimal]:
        rows = self.lake(
            f"SELECT completed_payment_count, gross_revenue FROM {REVENUE} "
            "WHERE revenue_month = DATE(?) AND policy_type = ?",
            month,
            policy_type,
        )
        return (rows[0][0], rows[0][1]) if rows else (0, Decimal("0.00"))

    def kafka_end_offsets(self) -> dict[int, int]:
        result = self.compose(
            "exec",
            "-T",
            "kafka",
            "/opt/kafka/bin/kafka-get-offsets.sh",
            "--bootstrap-server",
            "localhost:9092",
            "--topic",
            TOPIC,
            "--time",
            "-1",
            capture=True,
        )
        offsets = {}
        for line in result.stdout.splitlines():
            parts = line.strip().split(":")
            if len(parts) == 3 and parts[0] == TOPIC:
                offsets[int(parts[1])] = int(parts[2])
        return offsets

    def connector_running(self) -> bool:
        url = f"http://127.0.0.1:{self.env.get('KAFKA_CONNECT_HOST_PORT') or 8086}/connectors/payments-cdc/status"
        try:
            body = httpx.get(url, timeout=10).json()
        except (httpx.HTTPError, ValueError):
            return False
        tasks = body.get("tasks", [])
        return body.get("connector", {}).get("state") == "RUNNING" and all(t.get("state") == "RUNNING" for t in tasks)


def parse_size(text: str) -> float:
    text = text.strip()
    for unit, factor in (("GiB", 1024**3), ("MiB", 1024**2), ("KiB", 1024), ("GB", 1e9), ("MB", 1e6), ("kB", 1e3)):
        if text.endswith(unit):
            return float(text[: -len(unit)]) * factor
    return float(text[:-1]) if text.endswith("B") and text[:-1].replace(".", "").isdigit() else 0.0


def wait_for(check: Callable[[], Any], *, timeout: float, every: float = 3.0, what: str) -> Any:
    deadline = time.monotonic() + timeout
    while True:
        try:
            value = check()
        except Exception:  # noqa: BLE001 - a service that is still starting; keep polling
            value = None
        if value:
            return value
        if time.monotonic() > deadline:
            raise DemoError(f"timed out after {timeout:.0f} s waiting for {what}")
        time.sleep(every)


def port_in_use(port: int) -> bool:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.settimeout(0.5)
        return sock.connect_ex(("127.0.0.1", port)) == 0


# ------------------------------------------------------------------ prepare


def prepare(demo: Demo) -> None:
    """The lake the demo runs on: seeded sources, Silver and Gold, payments cut over to CDC."""
    if demo.compose("ps", "-a", "-q", capture=True).stdout.strip():
        raise DemoError(f"{PROJECT} already has containers: run `uv run scripts/demo.py down` first")
    config = json.loads(demo.compose("config", "--format", "json", capture=True).stdout)
    taken = sorted(
        f"{mapping['published']} ({name})"
        for name, service in config.get("services", {}).items()
        for mapping in service.get("ports", [])
        if mapping.get("published") and port_in_use(int(mapping["published"]))
    )
    if taken:
        raise DemoError("host port(s) already in use: " + ", ".join(taken))
    as_of = datetime.now(UTC).date().isoformat()

    demo.say("build the images (cached after the first time)")
    for image in ("spark", "hive-metastore", "customer-service", "policy-service", "payment-service", "claims-service"):
        demo.compose("build", image)
    demo.say("start the object store and the metadata database")
    demo.compose("up", "-d", "--wait", "seaweedfs", "platform-meta-db")
    demo.host("scripts/init_object_store.py")
    demo.host("-m", "ingestion.metadata", "migrate")

    demo.say("start the four sources and their services, seed them, extract to Bronze")
    demo.compose("up", "-d", "--wait", "crm-db", "policy-db", "payment-db", "claims-db")
    demo.compose("up", "-d", "--wait", "customer-service", "policy-service", "payment-service", "claims-service")
    demo.host("-m", "generator", "seed", "--size", "small")
    demo.host("scripts/drop_external_file.py")
    demo.host("-m", "ingestion.external", "external.country_region")
    demo.host("-m", "ingestion.extract", "--all")
    demo.host("-m", "ingestion.extract", "payment.payments", "--allow-disabled")
    demo.compose("stop", *SEED_ONLY)  # Bronze has their data; payment-db, its service and policy-db stay
    demo.memory("after the seed")

    demo.say(f"build Silver and Gold (as of {as_of})")
    demo.compose("up", "-d", "--wait", *CATALOG)
    demo.spark("scripts/init_iceberg.py")
    demo.spark("processing/silver/build.py", "--tables", "all")
    demo.spark("processing/silver/build.py", "--tables", "payments", "--allow-disabled")
    demo.spark("processing/gold/build.py", "--dataset", "all", "--as-of", as_of)

    demo.say("cut payments over to CDC (spec 3.3) and start Debezium, Kafka and the stream")
    demo.spark("processing/streaming/cutover_payments.py", role="STREAMING")
    demo.compose("up", "-d", "--wait", *STREAMING)
    demo.host("scripts/init_cdc.py")
    demo.compose("up", "-d", "--no-deps", STREAM)
    demo.compose("up", "-d", "--wait", "trino")
    demo.memory("with the stream and Trino")

    demo.say("wait until the stream has carried Debezium's snapshot into Silver")
    total = demo.lake("SELECT count(*) FROM silver.payments")[0][0]

    seen: list[int] = []

    def snapshot_streamed() -> bool:
        # Done when no batch-versioned row is left, or the few left stop changing: those are
        # payments the source deleted before Debezium started, which --finish marks (§3.3).
        left = demo.lake("SELECT count(*) FROM silver.payments WHERE _source_version = 0")[0][0]
        demo.say(f"  {total - left:,} of {total:,} payments carry a CDC version")
        seen.append(left)
        return left == 0 or (left <= total * 0.01 and seen[-2:] == [left, left] and len(seen) > 1)

    wait_for(snapshot_streamed, timeout=1800, every=20, what="the CDC snapshot to reach Silver")
    demo.spark("processing/streaming/cutover_payments.py", "--finish", role="STREAMING")
    demo.memory("ready")
    demo.say("ready: start the demo with `uv run scripts/demo.py run` (with the same --s3-port, if any)")


# ------------------------------------------------------------------ run


def pick_payment(demo: Demo, exclude: tuple[int, ...] = ()) -> dict[str, Any]:
    """A PENDING payment whose policy is in Silver, so Gold counts it once it is paid."""
    rows = demo.lake(
        "SELECT p.payment_id, p.amount, pol.policy_type FROM silver.payments p "
        "JOIN silver.policies pol ON pol.policy_id = p.policy_id "
        "WHERE p.status = 'PENDING' AND NOT p._is_deleted AND NOT p._dq_orphan "
        "ORDER BY p.payment_id DESC LIMIT 20"
    )
    for payment_id, amount, policy_type in rows:
        if payment_id in exclude:
            continue
        if demo.source_payment(payment_id)[0] == "PENDING":
            return {"payment_id": payment_id, "amount": amount, "policy_type": policy_type}
    raise DemoError("no PENDING payment with a policy in Silver")


def wait_silver_completed(demo: Demo, payment_id: int, *, timeout: float = 240) -> float:
    started = time.monotonic()

    def arrived() -> bool:
        row = demo.silver_payment(payment_id)
        return row is not None and row[0] == "COMPLETED"

    wait_for(arrived, timeout=timeout, every=2, what=f"payment {payment_id} to be COMPLETED in Silver")
    return time.monotonic() - started


def build_revenue(demo: Demo) -> float:
    started = time.monotonic()
    out = demo.spark("processing/gold/build.py", "--dataset", "monthly_revenue_v2", quiet=True)
    published = [line for line in out.splitlines() if '"PUBLISHED"' in line]
    if not published:
        raise DemoError(f"the Gold build did not publish:\n{out[-2000:]}")
    return time.monotonic() - started


def run(demo: Demo, record: Path | None) -> None:
    if not demo.container(STREAM, running_only=True) or not demo.connector_running():
        raise DemoError("the stream or the connector is not running: run `uv run scripts/demo.py prepare` first")
    month = datetime.now(UTC).date().replace(day=1).isoformat()
    timings: dict[str, float] = {}
    demo.started = time.monotonic()

    demo.act(1, "a payment the customer has not paid yet", "One row, seen in the source, in Silver and in Gold.")
    first = pick_payment(demo)
    pid, amount, policy_type = first["payment_id"], first["amount"], first["policy_type"]
    status, _, _, _ = demo.source_payment(pid)
    demo.say(f"Postgres payment_db.payments  id {pid}: {status}, {amount}, policy type {policy_type}")
    demo.say(f"Silver silver.payments         id {pid}: {demo.silver_payment(pid)[0]}")
    count0, gross0 = demo.revenue(month, policy_type)
    demo.say(f"Gold   {REVENUE} {month} {policy_type}: {count0} payments, gross {gross0}")

    demo.act(2, "the customer pays", "POST /v1/payments/{id}/complete: one committed change in Postgres.")
    paid_at = time.monotonic()
    body = demo.complete(pid)
    demo.say(f"Payment service answered 200: status {body.get('status')}, paymentDate {body.get('paymentDate')}")
    status, _, payment_date, _ = demo.source_payment(pid)
    demo.say(f"Postgres now: {status}, payment_date {payment_date}")

    demo.act(3, "CDC carries it to Silver", "Debezium reads the WAL, Kafka holds the event, Spark merges it.")
    wait_silver_completed(demo, pid)
    timings["postgres_to_silver_s"] = round(time.monotonic() - paid_at, 1)
    row = demo.silver_payment(pid)
    demo.say(f"Silver now: {row[0]}, payment_date {row[2]}, after {timings['postgres_to_silver_s']} s")
    events = demo.bronze_events(pid)
    demo.say(f"Bronze bronze.payments_cdc: {len(events)} events for id {pid} (op, status, LSN, partition, offset):")
    for event in events:
        demo.say(f"  {event}")

    demo.act(4, "Gold publishes it", f"The Gold build recomputes this month of {REVENUE}.")
    timings["gold_build_1_s"] = round(build_revenue(demo), 1)
    count1, gross1 = demo.revenue(month, policy_type)
    demo.say(
        f"Gold   {month} {policy_type}: {count1} payments, gross {gross1} (built in {timings['gold_build_1_s']} s)"
    )
    demo.say(f"Change: +{count1 - count0} payment, +{gross1 - gross0} (the payment was {amount})")
    if (count1 - count0, gross1 - gross0) != (1, amount):
        raise DemoError("Gold did not change by exactly the one payment")
    timings["postgres_to_gold_s"] = round(time.monotonic() - paid_at, 1)
    demo.memory("after Gold")

    demo.act(5, "the stream crashes (F4)", "docker kill: the Spark job dies; Postgres and Kafka keep working.")
    second = pick_payment(demo, exclude=(pid,))
    pid2, amount2, type2 = second["payment_id"], second["amount"], second["policy_type"]
    count_b, gross_b = demo.revenue(month, type2)  # already includes the first payment if the type is the same
    container = demo.container(STREAM)
    subprocess.run(["docker", "kill", container], check=True, capture_output=True)
    killed_at = time.monotonic()
    demo.say(f"killed {STREAM}; running now: {bool(demo.container(STREAM, running_only=True))}")
    before = demo.kafka_end_offsets()
    demo.complete(pid2)
    demo.say(f"second payment {pid2} ({amount2}, {type2}) is COMPLETED in Postgres")
    wait_for(
        lambda: sum(demo.kafka_end_offsets().values()) > sum(before.values()),
        timeout=60,
        what="the change to reach Kafka",
    )
    demo.say(f"Kafka has it: end offsets {before} -> {demo.kafka_end_offsets()}")
    time.sleep(20)
    demo.say(f"Silver after 20 s more: still {demo.silver_payment(pid2)[0]} (nobody is reading Kafka)")

    demo.act(6, "recovery", "rb-streaming-restart.md: `docker restart` the stream; it resumes from its checkpoint.")
    subprocess.run(["docker", "restart", container], check=True, capture_output=True)
    restarted_at = time.monotonic()
    demo.say(f"restarted {STREAM} after {restarted_at - killed_at:.0f} s down")
    timings["restart_to_silver_s"] = round(wait_silver_completed(demo, pid2, timeout=300), 1)
    events2 = demo.bronze_events(pid2)
    updates = [event for event in events2 if event[0] == "u"]
    rows2 = demo.silver_rows(pid2)
    demo.say(f"Silver: {demo.silver_payment(pid2)[0]}, {timings['restart_to_silver_s']} s after the restart")
    demo.say(f"no duplicate: {rows2} Silver row and {len(updates)} update event in Bronze for id {pid2}")
    if rows2 != 1 or len(updates) != 1:
        raise DemoError(f"expected 1 Silver row and 1 update event, found {rows2} and {len(updates)}")

    demo.act(7, "Gold again", "The payment made while the stream was down is in this month's revenue too.")
    timings["gold_build_2_s"] = round(build_revenue(demo), 1)
    count2, gross2 = demo.revenue(month, type2)
    demo.say(f"Gold   {month} {type2}: {count2} payments, gross {gross2} (built in {timings['gold_build_2_s']} s)")
    demo.say(f"Change: +{count2 - count_b} payment, +{gross2 - gross_b} (the payment was {amount2})")
    if (count2 - count_b, gross2 - gross_b) != (1, amount2):
        raise DemoError("Gold did not change by exactly the second payment")
    timings["total_s"] = round(time.monotonic() - demo.started, 1)
    peak = demo.memory("at the end")
    demo.say(f"DEMO PASSED in {timings['total_s'] / 60:.1f} min")

    if record:
        demo.record = {
            "ran_at": datetime.now(UTC).isoformat(timespec="seconds"),
            "project": PROJECT,
            "first_payment": {"payment_id": pid, "amount": str(amount), "policy_type": policy_type},
            "second_payment": {"payment_id": pid2, "amount": str(amount2), "policy_type": type2},
            "gold_first_type": {"before": [count0, str(gross0)], "after": [count1, str(gross1)]},
            "gold_second_type": {"before": [count_b, str(gross_b)], "after": [count2, str(gross2)]},
            "bronze_events_first": [list(map(str, event)) for event in events],
            "bronze_events_second": [list(map(str, event)) for event in events2],
            "timings": timings,
            "memory_gib_at_end": round(peak, 2),
        }
        record.parent.mkdir(parents=True, exist_ok=True)
        record.write_text(json.dumps(demo.record, indent=2) + "\n", encoding="utf-8")
        demo.say(f"wrote {record}")


# ------------------------------------------------------------------ main


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("command", choices=("prepare", "run", "down"))
    parser.add_argument("--s3-port", type=int, help="host port for the object store, instead of S3_HOST_PORT")
    parser.add_argument("--pause", action="store_true", help="run: wait for Enter before each act")
    parser.add_argument("--record", type=Path, help="run: write the timings and ids to this JSON file")
    args = parser.parse_args()
    demo = Demo(args.s3_port, pause=args.pause)
    try:
        if args.command == "prepare":
            prepare(demo)
        elif args.command == "run":
            run(demo, args.record)
        else:
            demo.compose("down", "-v")
            demo.say(f"removed {PROJECT} and its volumes")
    except DemoError as error:
        demo.say(f"FAILED: {error}")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
