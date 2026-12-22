"""Fixtures for the M6 chaos tests (spec §10.2, §14).

Run only with the `chaos` marker in the disposable `edl-chaos` Compose project, one group per run:

    COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_f1.py ...      # Group 1
    COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_group2a.py     # Group 2a
    COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_group2b_wal.py    # 2b F3
    COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_group2b_outbox.py # 2b F12
    COMPOSE_PROJECT_NAME=edl-chaos uv run pytest -m chaos tests/chaos/test_m6_group3.py         # Group 3

A test module names its group with ``CHAOS_GROUP`` (default ``group1``); a run that mixes
groups is refused, because each group starts its own stack. Safety rules (spec §10.2): the
project must be exactly `edl-chaos`, every Compose call passes `-p edl-chaos`, container labels
and host ports are checked, and cleanup uses `down -v` for `edl-chaos` only.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

import pytest
from chaos_support import (
    CHAOS_PROJECT,
    EVIDENCE_DIR,
    GROUP1_PROFILES,
    GROUP2A_PORT_VARS,
    GROUP2A_PROFILES,
    GROUP2A_SERVICES,
    GROUP2B_OUTBOX_PORT_VARS,
    GROUP2B_OUTBOX_SERVICES,
    GROUP2B_WAL_SERVICES,
    GROUP3_PORT_VARS,
    GROUP3_PROFILES,
    GROUP3_SEED_ONLY,
    GROUP3_SERVICES,
    ChaosConfigError,
    check_memory,
    check_ports,
    compose,
    load_environment,
    project_containers,
    run_host,
)

REPO_ROOT = Path(__file__).resolve().parents[2]
IDENTITIES_FILE = REPO_ROOT / "infrastructure" / "storage" / "seaweedfs" / "generated" / "s3.json"
BASELINE_PAYMENTS = 20
BASELINE_POLICIES = 5
STREAM_GROUPS = ("group2a", "group2b_wal", "group2b_outbox")


@pytest.fixture(scope="session")
def chaos_env() -> dict[str, str]:
    """Refuse to run unless the caller selected the exact edl-chaos project; return its env."""
    if os.environ.get("COMPOSE_PROJECT_NAME") != CHAOS_PROJECT:
        pytest.fail(
            f"chaos tests refuse to run: set COMPOSE_PROJECT_NAME={CHAOS_PROJECT} (it was "
            f"{os.environ.get('COMPOSE_PROJECT_NAME')!r})",
            pytrace=False,
        )
    env = load_environment()
    for key in ("COMPOSE_PROJECT_NAME", "S3_HOST_PORT", "S3_ENDPOINT_HOST"):
        os.environ[key] = env[key]
    return env


def _selected_group(session: pytest.Session) -> str:
    groups = {getattr(item.module, "CHAOS_GROUP", "group1") for item in session.items}
    if len(groups) != 1:
        pytest.fail(f"run one chaos group at a time; this run selects {sorted(groups)}", pytrace=False)
    return groups.pop()


def _check_identities() -> None:
    if not IDENTITIES_FILE.is_file():
        pytest.fail(
            f"missing {IDENTITIES_FILE.relative_to(REPO_ROOT)}; this test will not write the shared "
            "storage identities file. Prepare it outside the chaos project first.",
            pytrace=False,
        )


def _start_group1(env: dict[str, str]) -> None:
    check_ports(env)
    compose(*GROUP1_PROFILES, "up", "-d", "--build", "--wait", env=env, timeout=1200)
    check_memory("after start")
    run_host([sys.executable, "scripts/init_object_store.py"], env=env, timeout=180)
    run_host([sys.executable, "-m", "ingestion.metadata", "migrate"], env=env, timeout=180)
    run_host([sys.executable, "-m", "generator", "seed", "--size", "small"], env=env, timeout=900)


def _start_lake_and_services(
    env: dict[str, str], *, port_vars: dict[str, int], services: tuple[str, ...], images: tuple[str, ...]
) -> None:
    """The shared start of the stream groups: images, storage, metadata, services, namespaces."""
    import stream_support

    check_ports(env, port_vars)
    # Images first, one at a time: building while the stack runs costs memory.
    for image in images:
        compose(*GROUP2A_PROFILES, "build", image, env=env, timeout=3600)
    # Storage and its buckets first: on its first start the metastore opens the warehouse
    # bucket and waits for it, so it may start only after init_object_store.py.
    compose(*GROUP2A_PROFILES, "up", "-d", "--wait", "seaweedfs", "platform-meta-db", env=env, timeout=600)
    run_host([sys.executable, "scripts/init_object_store.py"], env=env, timeout=180)
    run_host([sys.executable, "-m", "ingestion.metadata", "migrate"], env=env, timeout=180)
    compose(*GROUP2A_PROFILES, "up", "-d", "--wait", *services, env=env, timeout=1200)
    check_memory("after start")
    # Iceberg namespaces and an empty silver.policies (PAY-004's reference table), as Spark batch.
    stream_support.spark_one_shot(
        env, GROUP2A_PROFILES, "/opt/edl/tests/chaos/stream_checks.py", "prepare", role="BATCH", timeout=900
    )
    check_memory("after the Spark prepare run")


def _start_group2a(env: dict[str, str], services: tuple[str, ...] = GROUP2A_SERVICES) -> None:
    """The payments stream: payment-db, Debezium, Kafka, stream-payments-cdc, lake and monitoring."""
    import stream_support

    _start_lake_and_services(env, port_vars=GROUP2A_PORT_VARS, services=services, images=("spark", "hive-metastore"))
    stream_support.configure_payment_cdc(env)
    # Rows that exist before the connector: Debezium's initial snapshot (op r) brings them.
    stream_support.insert_payments(env, BASELINE_PAYMENTS, tag="baseline")
    stream_support.register_payments_connector(env)
    stream_support.wait_published(env, {}, BASELINE_PAYMENTS, timeout=180)
    compose(*GROUP2A_PROFILES, "up", "-d", "--no-deps", "stream-payments-cdc", env=env, timeout=300)
    stream_support.wait_caught_up(env, timeout=900)
    check_memory("after the stream caught up")


def _start_group3(env: dict[str, str]) -> None:
    """The batch path: seeded sources, Bronze from the host extractor, Silver and Gold by Spark."""
    import batch_support

    p = GROUP3_PROFILES
    check_ports(env, GROUP3_PORT_VARS)
    for image in ("spark", "hive-metastore", "customer-service", "policy-service", "payment-service", "claims-service"):
        compose(*p, "build", image, env=env, timeout=3600)
    compose(*p, "up", "-d", "--wait", "seaweedfs", "platform-meta-db", env=env, timeout=600)
    run_host([sys.executable, "scripts/init_object_store.py"], env=env, timeout=180)
    run_host([sys.executable, "-m", "ingestion.metadata", "migrate"], env=env, timeout=180)
    compose(*p, "up", "-d", "--wait", *GROUP3_SERVICES, env=env, timeout=1200)
    check_memory("after start")
    run_host([sys.executable, "-m", "generator", "seed", "--size", "small"], env=env, timeout=1200)
    for contract in ("crm.customers", "policy.policies", "claims.claims"):
        code, result = batch_support.extract(env, contract)
        if code != 0 or result.get("status") != "COMMITTED":
            raise ChaosConfigError(f"baseline extraction of {contract} failed: {result}")
    # customers' DQ (CUS-004) reads silver.country_region: deliver and ingest the reference file.
    run_host([sys.executable, "scripts/drop_external_file.py"], env=env, timeout=180)
    run_host([sys.executable, "-m", "ingestion.external", "external.country_region"], env=env, timeout=300)
    # Data is in Bronze: the other sources and services are no longer needed.
    compose(*p, "stop", *GROUP3_SEED_ONLY, env=env, timeout=300)
    check_memory("after the seed and extraction")
    import stream_support

    stream_support.spark_one_shot(env, p, "/opt/edl/tests/chaos/stream_checks.py", "prepare", role="BATCH", timeout=900)
    code, lines, err = batch_support.silver_build(env, p, "country_region,customers,policies,claims")
    if code != 0:
        raise ChaosConfigError(f"baseline Silver build failed ({code}): {lines} {err}")
    code, lines, err = batch_support.gold_build(env, p, "claims_analytics")
    if code != 0 or not lines or lines[-1].get("status") != "PUBLISHED":
        raise ChaosConfigError(f"baseline Gold publish failed ({code}): {lines} {err}")
    check_memory("after the baseline Silver and Gold")


def _start_group2b_outbox(env: dict[str, str]) -> None:
    """The policy outbox: policy-db, policy-service, Debezium, Kafka, stream-policy-events, lake."""
    import cdc_support
    import stream_support

    _start_lake_and_services(
        env,
        port_vars=GROUP2B_OUTBOX_PORT_VARS,
        services=GROUP2B_OUTBOX_SERVICES,
        images=("spark", "hive-metastore", "policy-service"),
    )
    # Flyway has created the outbox table by now, so the publication can name it.
    stream_support.configure_cdc(env, "policy_db")
    # The connector first (its snapshot finds an empty outbox), then live sales: every outbox row
    # goes through the event router as an insert, as in production.
    stream_support.register_connector(env, cdc_support.POLICY_CONNECTOR_FILE)
    cdc_support.create_policies(env, BASELINE_POLICIES, first_customer=100)
    stream_support.wait_published(env, {}, BASELINE_POLICIES, timeout=180, topic=cdc_support.POLICY_TOPIC)
    compose(*GROUP2A_PROFILES, "up", "-d", "--no-deps", "stream-policy-events", env=env, timeout=300)
    stream_support.wait_caught_up(env, timeout=900, query=cdc_support.POLICY_QUERY, topic=cdc_support.POLICY_TOPIC)
    check_memory("after the stream caught up")


@pytest.fixture(scope="session", autouse=True)
def chaos_stack(chaos_env: dict[str, str], request: pytest.FixtureRequest):
    """Start the selected group's stack in edl-chaos, prepare it, and always clean it up at the end."""
    group = _selected_group(request.session)
    profiles = {"group3": GROUP3_PROFILES}.get(group, GROUP2A_PROFILES if group in STREAM_GROUPS else GROUP1_PROFILES)
    try:
        # Inspect labels before start: anything already labelled edl-chaos must be ours.
        existing = project_containers()
        print(f"\n[chaos] {group}: existing edl-chaos containers: {[c['name'] for c in existing]}")
        _check_identities()
        if group == "group2a":
            _start_group2a(chaos_env)
        elif group == "group2b_wal":
            _start_group2a(chaos_env, GROUP2B_WAL_SERVICES)
        elif group == "group2b_outbox":
            _start_group2b_outbox(chaos_env)
        elif group == "group3":
            _start_group3(chaos_env)
        elif group == "group1":
            _start_group1(chaos_env)
        else:
            pytest.fail(f"unknown chaos group {group!r}", pytrace=False)
        after = project_containers()
        assert after, "no edl-chaos containers exist after compose up"
        for container in after:
            assert container["project"] == CHAOS_PROJECT
        yield group
    finally:
        # Finalizer: only the edl-chaos project, after checking its labels. Never prune.
        try:
            for container in project_containers():
                if container["project"] != CHAOS_PROJECT:
                    raise ChaosConfigError(f"unexpected container {container}")
            compose(*profiles, "down", "-v", "--remove-orphans", env=chaos_env, timeout=600, check=False)
        except Exception as exc:  # noqa: BLE001 - keep the original test failure if cleanup fails
            print(f"[chaos] cleanup warning: {type(exc).__name__}: {exc}", file=sys.stderr)


@pytest.fixture(scope="session")
def evidence_dir() -> Path:
    EVIDENCE_DIR.mkdir(parents=True, exist_ok=True)
    return EVIDENCE_DIR
