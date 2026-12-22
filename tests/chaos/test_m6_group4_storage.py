"""Group 4 F9: the object store's disk near capacity.

Spec §10.2 F9, §12.2 StorageHigh. Runs only in the disposable edl-chaos project, marked `chaos`,
with ``infrastructure/compose/chaos-storage.yml``: SeaweedFS keeps its data on a 256 MiB tmpfs,
so the test fills a small, bounded disk and never the Docker disk. The stack
(tests/chaos/conftest.py) is SeaweedFS, platform_meta, crm_db with customer-service, and
monitoring; the extractor runs on the host, as Airflow's task would run it.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import batch_support as bs
import pytest
import storage_support as ss
from chaos_support import (
    GROUP4_STORAGE_PROFILES,
    REPO_ROOT,
    alert_evidence_text,
    bronze_rows,
    check_memory,
    find_firing_alert,
    prometheus_query,
    wait_for_firing_alert,
    wait_until,
)

pytestmark = pytest.mark.chaos
CHAOS_GROUP = "group4_storage"
P = GROUP4_STORAGE_PROFILES
CONTRACT = "crm.customers"
ALERT_RATIO = 0.82  # just over StorageHigh's 80%
STOP_LIMIT = 0.95  # spec §10.2: ingestion fails safely at 95% (SeaweedFS -volume.minFreeSpace=5)
GiB = 1024**3
EVIDENCE = REPO_ROOT / "docs" / "runbooks" / "evidence" / "m6-group4"


def write_evidence(filename: str, text: str) -> Path:
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    path = EVIDENCE / filename
    path.write_text(text, encoding="utf-8")
    return path


def _low_disk_volumes(env: dict[str, str]) -> int:
    """Volumes SeaweedFS has made read-only because free space fell under its 5% reserve."""
    series = prometheus_query(
        env, 'sum(SeaweedFS_volumeServer_read_only_volumes{job="seaweedfs", type="isDiskSpaceLow"})'
    )
    return int(float(series[0]["value"][1])) if series else 0


def _customer_ids(result: dict[str, Any]) -> set[int]:
    return {int(row["customer_id"]) for row in bronze_rows(CONTRACT, result["files"])}


def test_f9_storage_near_capacity(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    started = datetime.now(UTC)
    empty = ss.disk(env, P)

    # A batch written while the disk has room: read back at the end, when the disk is full.
    ss.create_customers(env, 5, tag="before")
    code, before = bs.extract(env, CONTRACT)
    assert code == 0 and before["status"] == "COMMITTED", before
    before_rows = bronze_rows(CONTRACT, before["files"])

    # 1. Over 80%: StorageHigh fires, and ingestion still works.
    ss.create_fill_bucket(env)
    high = ss.fill_until(env, P, ALERT_RATIO)
    alert = wait_for_firing_alert(env, "StorageHigh", timeout=600)
    write_evidence(
        "storage-high-alert.txt",
        alert_evidence_text(alert, context="M6 F9: SeaweedFS data disk (256 MiB tmpfs) filled past 80% (edl-chaos)"),
    )
    ss.create_customers(env, 5, tag="high")
    code, at_high = bs.extract(env, CONTRACT)
    assert code == 0 and at_high["status"] == "COMMITTED", at_high

    # 2. Keep writing until Bronze itself is refused. Writes must stop before the disk is full;
    #    where they stop, and whether SeaweedFS's 5% reserve did it, is recorded.
    refused = ss.fill_until_refused(env, P)
    stop = refused["bronze_bucket"]["at_refusal"]
    assert stop["used_bytes"] < stop["size_bytes"], refused
    low_disk_volumes = wait_until(
        lambda: _low_disk_volumes(env) if stop["ratio"] >= STOP_LIMIT else -1,
        timeout=180,
        interval=10,
        message="SeaweedFS did not mark its volumes read-only for low disk space",
    )

    # 3. A batch on the full disk fails without committing; the watermark holds; old data reads.
    held = ss.create_customers(env, 5, tag="held")
    watermark_before = bs.watermark("crm", "customers")
    code, failed = bs.extract(env, CONTRACT)
    assert code == 1 and failed["status"] == "FAILED", failed
    failed_batch = bs.batches("crm", "customers")[-1]
    assert failed_batch["status"] == "FAILED", failed_batch
    assert bs.watermark("crm", "customers") == watermark_before
    assert bronze_rows(CONTRACT, before["files"]) == before_rows

    # 4. Recovery: delete what retention allows (the filler), reclaim the space, rerun.
    deleted = ss.delete_fill(env)
    vacuum_output = ss.vacuum(env, P)
    freed = ss.disk(env, P)
    assert freed["ratio"] < 0.5, (freed, vacuum_output)
    writable_after_s = ss.wait_writable(env)
    code, recovered = bs.extract(env, CONTRACT)
    assert code == 0 and recovered["status"] == "COMMITTED", recovered.get("error")
    recovered_start = datetime.fromisoformat(recovered["window_start"].replace("Z", "+00:00"))
    assert recovered_start == failed_batch["window_start"], (recovered["window_start"], failed_batch)
    assert set(held) <= _customer_ids(recovered), "the customers held back must be in the recovery batch"
    wait_until(
        lambda: find_firing_alert(env, "StorageHigh") is None,
        timeout=600,
        interval=10,
        message="StorageHigh did not clear",
    )
    memory = check_memory("F9 after recovery")
    evidence = {
        "scenario": "F9 object store disk near capacity (SeaweedFS on a 256 MiB tmpfs)",
        "started_at": started.isoformat(timespec="seconds"),
        "disk_at_start": empty,
        "batch_before_filling": {"batch": before["batch_id"], "rows": before["rows"]},
        "over_80_percent": {
            "filler_objects": high["objects"],
            "disk_ratio": high["ratio"],
            "alert": alert["labels"],
            "alert_active_at": alert.get("activeAt"),
            "extraction": {"batch": at_high["batch_id"], "status": at_high["status"], "rows": at_high["rows"]},
        },
        "write_refused": refused,
        "volumes_read_only_for_low_disk": low_disk_volumes if stop["ratio"] >= STOP_LIMIT else "not reached",
        "batch_on_full_disk": {
            "status": failed["status"],
            "error": failed["error"],
            "batch": failed_batch["batch_id"],
            "watermark_unchanged": str(watermark_before),
            "customers_held_at_source": held,
        },
        "old_bronze_batch_readable": True,
        "recovery": {
            "filler_objects_deleted": deleted,
            "disk_after_vacuum": freed,
            "bronze_writable_again_after_s": writable_after_s,
            "batch": recovered["batch_id"],
            "rows": recovered["rows"],
            "window_start": recovered["window_start"],
            "alert_cleared": True,
        },
        "edl_chaos_memory_gib": round(memory / GiB, 2),
    }
    write_evidence("f9-storage-near-capacity.json", json.dumps(evidence, indent=2, default=str))
