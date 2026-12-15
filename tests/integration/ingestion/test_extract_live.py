"""The batch extractors against the running stack (spec §5.1, §18 M1 acceptance criteria).

Needs the source databases, the services (for the incremental test), the object store with
its buckets, and the platform_meta schema:
    docker compose --profile sources --profile apps --profile lake up -d --wait
    uv run python scripts/init_object_store.py
    uv run python -m ingestion.metadata migrate
    uv run pytest -m integration tests/integration/ingestion

The replay tests use windows at a random offset in 2025 and delete their own batches (Bronze
objects and batch_runs rows) afterwards. A replay never moves a watermark (it does not join
up with it), so the real incremental state is untouched. The incremental test runs the real
crm.customers extractor and changes one customer through the API, as `generator simulate`
would, then puts the old value back.
"""

from __future__ import annotations

import io
import os
import random
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta

import httpx
import psycopg
import pyarrow.parquet as pq
import pytest
from bson import Decimal128, ObjectId

from ingestion import bronze, contracts, extract, sources
from ingestion.metadata.schema import Connection
from ingestion.metadata.store import MetadataStore
from ingestion.objectstore import S3ObjectStore
from ingestion.sources import Window

pytestmark = pytest.mark.integration

ALL = ("crm.customers", "policy.policies", "payment.payments", "claims.claims")
PG_TYPES = {
    "bigint": {"bigint"},
    "integer": {"integer"},
    "string": {"character varying", "character", "text"},
    "boolean": {"boolean"},
    "decimal": {"numeric"},
    "date": {"date"},
    "timestamp": {"timestamp with time zone"},
    "json": {"json", "jsonb"},
}
BSON_TYPES = {
    "bigint": (int,),
    "integer": (int,),
    "string": (str, ObjectId),
    "boolean": (bool,),
    "decimal": (Decimal128,),
    "date": (str,),
    "timestamp": (datetime,),
    "json": (list, dict),
}


@pytest.fixture(scope="module")
def objects() -> S3ObjectStore:
    sources.load_env()
    store = S3ObjectStore.bronze_from_env()
    try:
        store.list("_staging/")
    except Exception as exc:  # noqa: BLE001
        pytest.fail(
            f"Bronze bucket not reachable as the ingestion component; start the lake profile and run "
            f"scripts/init_object_store.py ({exc})"
        )
    return store


@pytest.fixture(scope="module")
def metadata():
    connection = Connection.from_env()
    try:
        if connection.missing():
            pytest.fail("platform_meta schema not applied; run: uv run python -m ingestion.metadata migrate")
    except psycopg.OperationalError as exc:
        pytest.fail(f"platform_meta not reachable ({exc})")
    with MetadataStore() as store:
        yield store


@pytest.fixture
def replays(objects):
    """Batch ids created by a test; their objects and batch_runs rows are removed afterwards."""
    created: list[str] = []
    yield created
    with Connection.from_env().connect("app", autocommit=True) as conn:
        for batch_id in created:
            keys = [
                key
                for key in objects.list("")
                if f"batch_id={batch_id}/" in key or key.startswith(bronze.staging_prefix(batch_id))
            ]
            objects.delete(keys)
            conn.execute("DELETE FROM batch_runs WHERE batch_id = %s", (batch_id,))


def random_window(days: int = 28) -> Window:
    start = datetime(2025, 2, 1, tzinfo=UTC) + timedelta(seconds=random.randrange(1, 10_000_000))
    return Window(start, start + timedelta(days=days))


def count_in_source(contract: contracts.Contract, window: Window) -> int:
    if contract.is_document:
        mongo = sources.MongoSource(contract)
        try:
            return mongo.client[mongo.DATABASE][contract.source_entity].count_documents(
                {contract.watermark: {"$gte": window.start, "$lt": window.end}}
            )
        finally:
            mongo.close()
    source = sources.for_contract(contract)
    assert isinstance(source, sources.PostgresSource)
    with source.connect(autocommit=True) as conn:
        return conn.execute(
            f"SELECT count(*) FROM {contract.source_entity} "
            f"WHERE {contract.watermark} >= %s AND {contract.watermark} < %s",
            (window.start, window.end),
        ).fetchone()[0]


def read_batch(objects, files):
    return [pq.read_table(io.BytesIO(objects.get(key))) for key in files]


def run(metadata, objects, name: str, window: Window | None = None, **kwargs) -> extract.Result:
    contract = contracts.load(name)
    source = sources.for_contract(contract)
    try:
        return extract.Extractor(metadata, objects, **kwargs).run(contract, source, window=window)
    finally:
        if isinstance(source, (sources.MongoSource, sources.ClaimsApiSource)):
            source.close()


# ------------------------------------------------------------------ contracts vs. sources


@pytest.mark.parametrize("name", [n for n in ALL if not contracts.load(n).is_document])
def test_postgres_contract_matches_the_source_table(name):
    sources.load_env()
    contract = contracts.load(name)
    with sources.for_contract(contract).connect(autocommit=True) as conn:
        rows = conn.execute(
            "SELECT column_name, data_type, is_nullable, numeric_precision, numeric_scale "
            "FROM information_schema.columns WHERE table_schema = 'public' AND table_name = %s",
            (contract.source_entity,),
        ).fetchall()
    actual = {row[0]: row[1:] for row in rows}
    for column in contract.columns:
        assert column.name in actual, f"{name}: source has no column {column.name}"
        data_type, nullable, precision, scale = actual[column.name]
        assert data_type in PG_TYPES[column.type], f"{name}.{column.name}: {data_type} is not {column.type}"
        if column.type == "decimal":
            assert (precision, scale) == (column.precision, column.scale), f"{name}.{column.name}"
        if not column.nullable:
            assert nullable == "NO", f"{name}.{column.name}: the contract says NOT NULL, the source allows NULL"


def test_claims_contract_matches_the_documents():
    sources.load_env()
    contract = contracts.load("claims.claims")
    source = sources.MongoSource(contract)
    try:
        documents = list(source.client[source.DATABASE][contract.source_entity].aggregate([{"$sample": {"size": 200}}]))
    finally:
        source.close()
    assert documents, "claims_db has no claims; seed it with the generator first"
    for document in documents:
        for column in contract.columns:
            value = document.get(column.name)
            if value is None:
                assert column.nullable, f"{document['claim_id']}: {column.name} missing but not nullable"
                continue
            assert isinstance(value, BSON_TYPES[column.type]), (
                f"{document['claim_id']}.{column.name}: {type(value).__name__} is not {column.type}"
            )


# ------------------------------------------------------------------ acceptance criteria


@pytest.mark.parametrize("name", ALL)
def test_each_extractor_lands_bronze_with_every_metadata_column(metadata, objects, replays, name):
    contract = contracts.load(name)
    window = random_window(days=90)

    result = run(metadata, objects, name, window, chunk_size=2_000)
    replays.append(result.batch_id)

    assert result.status == "COMMITTED"
    assert result.rows == count_in_source(contract, window)
    tables = read_batch(objects, result.files)
    expected = bronze.bronze_schema(contract).names
    record_ids: set[str] = set()
    for table in tables:
        assert table.schema.names == expected
        for column in contracts.BRONZE_METADATA_COLUMNS:
            assert table.column(column).null_count == 0, f"{name}: NULL in {column}"
        assert set(table.column("_batch_id").to_pylist()) == {result.batch_id}
        assert set(table.column("_contract_version").to_pylist()) == {contract.version}
        record_ids.update(table.column("_record_id").to_pylist())
    assert len(record_ids) == result.rows, "one record id per row"
    assert metadata.batch(result.batch_id).files == result.files


def test_rerunning_the_same_window_produces_identical_bronze(metadata, objects, replays):
    window = random_window()
    first = run(metadata, objects, "payment.payments", window, chunk_size=500)
    replays.append(first.batch_id)
    assert len(first.files) > 1, "pick a window with more than one chunk"
    before = {key: objects.get(key) for key in first.files}

    again = run(metadata, objects, "payment.payments", window, chunk_size=500)

    assert again.batch_id == first.batch_id
    assert again.files == first.files
    assert {key: objects.get(key) for key in again.files} == before
    prefix = first.files[0].rsplit("/", 1)[0] + "/"
    assert objects.list(prefix) == first.files, "no extra files in the batch path"
    assert metadata.batch(first.batch_id).attempt == 2


def test_killing_an_extractor_mid_run_commits_nothing(metadata, objects, replays):
    contract = contracts.load("payment.payments")
    window = random_window(days=120)
    batch_id = extract.batch_id(contract.source_system, contract.source_entity, window)
    replays.append(batch_id)
    watermark_before = metadata.watermark(contract.source_system, contract.source_entity)
    staging = bronze.staging_prefix(batch_id)

    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "ingestion.extract",
            contract.name,
            "--allow-disabled",  # payments are streamed from M4; the batch path stays for replays (§3.3)
            "--chunk-size",
            "100",
            "--window-start",
            extract._iso(window.start),
            "--window-end",
            extract._iso(window.end),
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env={**os.environ},
    )
    try:
        deadline = time.monotonic() + 60
        while not objects.list(staging):
            assert process.poll() is None, "the extractor ended before it staged a file"
            assert time.monotonic() < deadline, "the extractor never staged a file"
            time.sleep(0.02)
        assert process.poll() is None, "the extractor finished before it could be killed"
        process.kill()  # SIGKILL / TerminateProcess: no clean-up code runs
    finally:
        process.wait(timeout=30)

    batch = metadata.batch(batch_id)
    assert batch.status == "RUNNING", "registered, never committed"
    assert batch.files is None
    assert metadata.watermark(contract.source_system, contract.source_entity) == watermark_before

    # The next run of the same window recovers: same batch, staging cleaned, complete data.
    result = run(metadata, objects, contract.name, window, chunk_size=100)
    assert (result.batch_id, result.status) == (batch_id, "COMMITTED")
    assert result.rows == count_in_source(contract, window)
    assert objects.list(staging) == []


def test_killing_claims_extractor_mid_run_resumes_from_stored_cursor(metadata, objects, replays):
    """§18 M2: killing the Claims API extractor mid-run and retrying resumes from the cursor with no duplicates."""
    contract = contracts.load("claims.claims")
    window = random_window(days=180)
    batch_id = extract.batch_id(contract.source_system, contract.source_entity, window)
    replays.append(batch_id)
    staging = bronze.staging_prefix(batch_id)

    process = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "ingestion.extract",
            contract.name,
            "--chunk-size",
            "20",
            "--window-start",
            extract._iso(window.start),
            "--window-end",
            extract._iso(window.end),
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        env={**os.environ, "CLAIMS_SOURCE": "api"},
    )
    try:
        deadline = time.monotonic() + 60
        while (
            metadata.resume_cursor(batch_id) is None
            or len([k for k in objects.list(staging) if k.endswith(".parquet")]) < 2
        ):
            assert process.poll() is None, "the claims extractor ended before advancing its cursor"
            assert time.monotonic() < deadline, "the claims extractor never advanced its cursor"
            time.sleep(0.05)
        process.kill()
    finally:
        process.wait(timeout=30)

    saved_cursor = metadata.resume_cursor(batch_id)
    assert saved_cursor is not None
    assert metadata.batch(batch_id).status == "RUNNING"

    # Retrying adopts staged parts up to the checkpoint and finishes with exact source row count.
    api_source = sources.ClaimsApiSource.from_env(contract, page_size=20)
    try:
        result = extract.Extractor(metadata, objects, chunk_size=20).run(contract, api_source, window=window)
    finally:
        api_source.close()
    assert (result.batch_id, result.status) == (batch_id, "COMMITTED")
    expected_rows = count_in_source(contract, window)
    assert result.rows == expected_rows
    claim_ids = [row["claim_id"] for table in read_batch(objects, result.files) for row in table.to_pylist()]
    assert len(claim_ids) == expected_rows
    assert len(set(claim_ids)) == expected_rows


def test_throttled_claims_api_completes_under_429(metadata, objects, replays):
    """§18 M2: forcing the extractor past claims-service's 10 req/s limit hits 429 and still completes."""
    contract = contracts.load("claims.claims")
    window = random_window(days=365)
    source = sources.ClaimsApiSource.from_env(contract, page_size=10, min_interval_s=0.0)
    statuses: list[int] = []
    client = source._http()
    original_get = client.get

    def tracking_get(*args, **kwargs):
        response = original_get(*args, **kwargs)
        statuses.append(response.status_code)
        return response

    client.get = tracking_get  # type: ignore[method-assign]
    try:
        result = extract.Extractor(metadata, objects, chunk_size=10).run(contract, source, window=window)
    finally:
        source.close()

    replays.append(result.batch_id)
    assert result.status == "COMMITTED"
    assert 429 in statuses, f"expected live 429 rate-limit responses, saw {statuses}"
    assert result.rows == count_in_source(contract, window)


def test_an_incremental_run_after_a_change_picks_up_only_changed_rows(metadata, objects):
    """Uses the real crm.customers watermark, like a scheduled run would."""
    contract = contracts.load("crm.customers")
    caught_up = run(metadata, objects, contract.name)
    assert caught_up.status == "COMMITTED"
    previous_end = datetime.fromisoformat(caught_up.window_end)

    base = os.environ.get(
        "CUSTOMER_SERVICE_URL", f"http://127.0.0.1:{os.environ.get('CUSTOMER_SERVICE_HOST_PORT', 8081)}"
    )
    headers = {"Authorization": f"ApiKey {os.environ['SIMULATOR_API_KEY']}"}
    with sources.for_contract(contract).connect(autocommit=True) as conn:
        customer_id, city = conn.execute(
            "SELECT customer_id, city FROM customers WHERE deleted_at IS NULL AND city IS NOT NULL "
            "ORDER BY customer_id LIMIT 1"
        ).fetchone()
    with httpx.Client(base_url=base, headers=headers, timeout=10) as api:
        response = api.patch(f"/v1/customers/{customer_id}", json={"city": f"Changed {random.randrange(10**6)}"})
        assert response.status_code == 200, response.text
        try:
            result = run(metadata, objects, contract.name)
        finally:
            api.patch(f"/v1/customers/{customer_id}", json={"city": city})

    assert result.status == "COMMITTED"
    rows = [row for table in read_batch(objects, result.files) for row in table.to_pylist()]
    assert customer_id in {row["customer_id"] for row in rows}
    # Only rows changed since the last run, plus the overlap window (§5.1 step 2).
    oldest_allowed = previous_end - extract.DEFAULT_OVERLAP
    assert all(row["updated_at"] >= oldest_allowed for row in rows)
    assert len(rows) < 1_000, "an incremental run must not re-extract the table"
