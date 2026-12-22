"""F11: Claims API slow or rate-limiting (429, latency) (spec §10.2, §5.1, M6).

Reuses the existing Claims API unit and live integration tests; adds the chaos-profile
latency path and checks counts/checksum after recovery. Runs only in edl-chaos.
"""

from __future__ import annotations

import hashlib
import subprocess
import sys
import time
from datetime import UTC, datetime, timedelta

import httpx
import pytest
from chaos_support import (
    REPO_ROOT,
    bronze_checksum,
    bronze_rows,
    write_evidence,
)

from ingestion import contracts, extract, sources
from ingestion.metadata.store import MetadataStore
from ingestion.objectstore import S3ObjectStore
from ingestion.sources import Window

pytestmark = pytest.mark.chaos

CLAIMS_URL = "http://127.0.0.1:8084"


def _claims_window() -> tuple[Window, int]:
    """A bounded window with enough seeded claims for several pages (not copied test data)."""
    contract = contracts.load("claims.claims")
    mongo = sources.MongoSource(contract)
    try:
        collection = mongo.client[mongo.DATABASE][contract.source_entity]
        bounds = list(
            collection.aggregate(
                [{"$group": {"_id": None, "min": {"$min": "$updated_at"}, "max": {"$max": "$updated_at"}}}]
            )
        )
        assert bounds and bounds[0].get("min") is not None, "claims_db has no seeded claims"
        start = bounds[0]["min"].astimezone(UTC)
        maximum = bounds[0]["max"].astimezone(UTC)
        for days in range(1, 400):
            end = min(start + timedelta(days=days), maximum + timedelta(seconds=1))
            count = collection.count_documents({"updated_at": {"$gte": start, "$lt": end}})
            if count >= 15:
                return Window(start, end), count
    finally:
        mongo.close()
    pytest.fail("could not find a bounded claims window with at least 15 rows")


def _bronze_raw_checksum(files: list[str]) -> str:
    store = S3ObjectStore.bronze_from_env()
    digest = hashlib.sha256()
    for key in files:
        digest.update(store.get(key))
    return digest.hexdigest()


def test_f11_reuses_existing_claims_api_tests(chaos_env: dict[str, str]) -> None:
    """Unit 429/Retry-After/cursor tests and the live throttling/cursor-resume tests, reused as-is."""
    unit = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-p",
            "no:cacheprovider",
            "-q",
            "tests/unit/ingestion/test_sources_api.py",
        ],
        cwd=REPO_ROOT,
        env=chaos_env,
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    assert unit.returncode == 0, unit.stdout + unit.stderr[-3000:]

    nodes = [
        "tests/integration/ingestion/test_extract_live.py::test_throttled_claims_api_completes_under_429",
        "tests/integration/ingestion/test_extract_live.py::test_killing_claims_extractor_mid_run_resumes_from_stored_cursor",
    ]
    live = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-p",
            "no:cacheprovider",
            "-q",
            "-m",
            "integration",
            *nodes,
        ],
        cwd=REPO_ROOT,
        env=chaos_env,
        capture_output=True,
        text=True,
        timeout=600,
        check=False,
    )
    assert live.returncode == 0, live.stdout + live.stderr[-3000:]

    write_evidence(
        "f11-reused-tests.txt",
        f"captured_at_utc: {datetime.now(UTC).isoformat(timespec='seconds')}\n"
        "unit tests: tests/unit/ingestion/test_sources_api.py\n"
        f"unit result: {unit.stdout.strip().splitlines()[-1] if unit.stdout.strip() else 'passed'}\n"
        "live tests: test_throttled_claims_api_completes_under_429, "
        "test_killing_claims_extractor_mid_run_resumes_from_stored_cursor\n"
        f"live result: {live.stdout.strip().splitlines()[-1] if live.stdout.strip() else 'passed'}\n",
    )
    print("\n[F11] reused Claims API unit and live throttling/cursor tests passed")


def test_f11_slow_claims_api_recovers_with_exact_counts_and_checksum(chaos_env: dict[str, str]) -> None:
    contract = contracts.load("claims.claims")
    window, expected_count = _claims_window()
    metadata = MetadataStore()
    objects = S3ObjectStore.bronze_from_env()
    admin_headers = {"Authorization": f"ApiKey {chaos_env['ADMIN_API_KEY']}"}
    extractor_headers = {"Authorization": f"ApiKey {chaos_env['EXTRACTOR_API_KEY']}"}
    base_url = chaos_env.get("CLAIMS_API_URL", CLAIMS_URL).rstrip("/")

    with httpx.Client(headers=admin_headers, timeout=15) as admin:
        # The chaos endpoints require the admin key.
        denied = httpx.put(
            f"{base_url}/chaos",
            json={"latencyMs": 250, "errorRate": 0.0, "outage": False},
            headers=extractor_headers,
            timeout=15,
        )
        assert denied.status_code in (401, 403), denied.text

        applied = admin.put(f"{base_url}/chaos", json={"latencyMs": 250, "errorRate": 0.0, "outage": False})
        assert applied.status_code == 200, applied.text
        assert applied.json()["latencyMs"] == 250

        try:
            # Prove the latency is live on the extraction API.
            started = time.monotonic()
            probe = httpx.get(
                f"{base_url}/v1/claims",
                params={"limit": 1, "updatedSince": window.start.isoformat().replace("+00:00", "Z")},
                headers=extractor_headers,
                timeout=15,
            )
            probe_elapsed = time.monotonic() - started
            assert probe.status_code == 200, probe.text
            assert probe_elapsed >= 0.2, f"chaos latency was not applied ({probe_elapsed:.2f}s)"

            # First run with the slow API: a bounded window over several pages.
            api_source = sources.ClaimsApiSource.from_env(contract, page_size=6, min_interval_s=0.0)
            try:
                result = extract.Extractor(metadata, objects, chunk_size=6).run(contract, api_source, window=window)
            finally:
                api_source.close()
            assert result.status == "COMMITTED"
            assert result.rows == expected_count
            assert result.duration_s >= 0.2, "the slow API did not slow the batch"
            assert metadata.resume_cursor(result.batch_id) is not None, "the resumable cursor was not stored"

            batch = metadata.batch(result.batch_id)
            assert batch is not None and batch.status == "COMMITTED" and batch.row_count == expected_count
            files = list(batch.files or [])
            rows = bronze_rows("claims.claims", files)
            assert len(rows) == expected_count
            claim_ids = [row["claim_id"] for row in rows]
            assert len(set(claim_ids)) == expected_count, "duplicate claim in Bronze"
            first_checksum = bronze_checksum("claims.claims", files)
            first_raw = _bronze_raw_checksum(files)

            # Recover: turn the latency off, replay the same window; output must be identical.
            reset = admin.delete(f"{base_url}/chaos")
            assert reset.status_code == 200, reset.text
            assert reset.json()["latencyMs"] == 0
            offline = admin.get(f"{base_url}/chaos")
            assert offline.status_code == 200 and offline.json()["latencyMs"] == 0

            replay_source = sources.ClaimsApiSource.from_env(contract, page_size=6, min_interval_s=0.0)
            try:
                again = extract.Extractor(metadata, objects, chunk_size=6).run(contract, replay_source, window=window)
            finally:
                replay_source.close()
            assert again.status == "COMMITTED"
            assert again.batch_id == result.batch_id
            assert again.rows == expected_count
            replay_batch = metadata.batch(again.batch_id)
            assert replay_batch is not None and replay_batch.attempt == 2
            second_files = list(replay_batch.files or [])
            assert second_files == files
            assert bronze_checksum("claims.claims", second_files) == first_checksum
            assert _bronze_raw_checksum(second_files) == first_raw
            assert len({row["claim_id"] for row in bronze_rows("claims.claims", second_files)}) == expected_count
            print(
                f"\n[F11] slow API batch {result.batch_id} rows={result.rows} "
                f"duration={result.duration_s}s probe={probe_elapsed:.2f}s checksum={first_checksum[:16]}"
            )
        finally:
            # Always turn the chaos fault off, even on failure.
            admin.delete(f"{base_url}/chaos")
            final = admin.get(f"{base_url}/chaos")
            assert final.status_code == 200 and final.json()["latencyMs"] == 0
            assert final.json()["outage"] is False and final.json()["errorRate"] == 0.0
