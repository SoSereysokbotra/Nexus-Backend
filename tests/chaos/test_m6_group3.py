"""Group 3: F5 batch crash mid-write, F10 bad transformation, F8 schema drift at the source.

Spec §7, §8.5, §10.2, §11. Runs only in the disposable edl-chaos project, marked `chaos`, one
failure at a time, in this order (pytest keeps the file order): F5, F10, F8. The stack
(tests/chaos/conftest.py) seeds the sources with the generator, extracts customers, policies and
claims on the host, builds their Silver tables and publishes ``gold.claims_analytics``. Silver
and Gold run as one-shot Spark jobs with the BATCH role, as Airflow's tasks do.
"""

from __future__ import annotations

import io
import json
import shutil
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import batch_support as bs
import cdc_support as cdc
import pyarrow.parquet as pq
import pytest
from chaos_support import (
    GROUP3_PROFILES,
    REPO_ROOT,
    alert_evidence_text,
    check_memory,
    find_firing_alert,
    wait_for_firing_alert,
    wait_until,
)

pytestmark = pytest.mark.chaos
CHAOS_GROUP = "group3"
P = GROUP3_PROFILES
GOLD = "claims_analytics"
KILL_DELAY_S = 3  # after the Silver run is recorded RUNNING, before it can commit
GiB = 1024**3
EVIDENCE = REPO_ROOT / "docs" / "runbooks" / "evidence" / "m6-group3"


def write_evidence(filename: str, text: str) -> Path:
    EVIDENCE.mkdir(parents=True, exist_ok=True)
    path = EVIDENCE / filename
    path.write_text(text, encoding="utf-8")
    return path


def _policies(env: dict[str, str]) -> dict[str, Any]:
    return bs.state(env, P, silver="policies")["silver"]["policies"]


def _assert_source_equals_silver(silver: dict[str, Any]) -> dict[str, Any]:
    """Every source row is in Silver unchanged, or in quarantine (it failed DQ); nothing else."""
    result = bs.compare_policies(silver)
    assert result["missing_not_quarantined"] == [], result
    assert result["extra_in_silver"] == [], result
    assert result["differing"] == [], result
    assert result["duplicate_ids_in_silver"] == 0, result
    assert result["source_count"] == result["silver_count"] + result["missing_count"], result
    assert result["source_checksum_of_loaded"] == result["silver_checksum"], result
    keys = ("source_count", "silver_count", "missing_count", "silver_checksum")
    return {k: result[k] for k in keys}


def _last(lines: list[dict[str, Any]]) -> dict[str, Any]:
    assert lines, "the job printed no result"
    return lines[-1]


# ---------------------------------------------------------------------------------------- F5


def test_f5_silver_job_killed_mid_write(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    before = _policies(env)
    runs_before = {run["run_id"] for run in bs.silver_runs("policy.policies")}
    started = datetime.now(UTC)

    # New source rows, landed in Bronze: one pending batch for Silver.
    cdc.create_policies(env, 30, first_customer=500)
    code, extracted = bs.extract(env, "policy.policies")
    assert code == 0 and extracted["status"] == "COMMITTED" and extracted["rows"] >= 30, extracted
    pending = bs.pending_batches("policy", "policies")
    assert extracted["batch_id"] in pending

    container = bs.start_detached(env, P, "/opt/edl/processing/silver/build.py", "--tables", "policies")
    try:

        def new_run() -> dict[str, Any] | None:
            runs = [r for r in bs.silver_runs("policy.policies") if r["run_id"] not in runs_before]
            return runs[-1] if runs else None

        run = wait_until(new_run, timeout=600, interval=1, message="the Silver run did not start")
        time.sleep(KILL_DELAY_S)
        at_kill = next(r for r in bs.silver_runs("policy.policies") if r["run_id"] == run["run_id"])
        assert at_kill["status"] == "RUNNING", f"the job finished before the kill: {at_kill}"
        bs.kill_container(container)
        killed_at = datetime.now(UTC)
    finally:
        bs.remove_container(container)

    # Nothing committed: the run never reaches COMMITTED, the batch stays pending.
    killed = next(r for r in bs.silver_runs("policy.policies") if r["run_id"] == run["run_id"])
    assert killed["status"] != "COMMITTED", killed
    assert extracted["batch_id"] in bs.pending_batches("policy", "policies")

    # Readers see a whole snapshot: the old one, or (if the kill came after the MERGE commit)
    # one that holds every new row. Never a part of the batch.
    mid = _policies(env)
    if mid["current_snapshot"] == before["current_snapshot"]:
        outcome = "previous snapshot kept"
        assert mid["checksum"] == before["checksum"] and mid["count"] == before["count"]
    else:
        outcome = "MERGE had committed: a whole new snapshot"
        _assert_source_equals_silver(mid)

    # Recovery: the retry (Airflow's retry, here by hand) reads the still-pending batch again.
    code, lines, err = bs.silver_build(env, P, "policies")
    assert code == 0, err
    retry = _last(lines)
    assert retry["status"] == "COMMITTED", retry
    after = _policies(env)
    comparison = _assert_source_equals_silver(after)
    assert bs.pending_batches("policy", "policies") == []
    memory = check_memory("F5 after recovery")
    evidence = {
        "scenario": "F5 Silver batch job killed (SIGKILL) mid-write",
        "started_at": started.isoformat(timespec="seconds"),
        "new_source_rows": extracted["rows"],
        "bronze_batch": extracted["batch_id"],
        "killed_run": {"run_id": run["run_id"], "status_after_kill": killed["status"]},
        "killed_seconds_after_run_start": round((killed_at - run["started_at"]).total_seconds(), 1),
        "silver_after_kill": {
            "outcome": outcome,
            "snapshot_before": before["current_snapshot"],
            "snapshot_after_kill": mid["current_snapshot"],
            "count_before": before["count"],
            "count_after_kill": mid["count"],
        },
        "retry": {k: retry.get(k) for k in ("run_id", "status", "batches", "rows_read", "rows_loaded")},
        "silver_snapshot_after_retry": after["current_snapshot"],
        "source_vs_silver": comparison,
        "edl_chaos_memory_gib": round(memory / GiB, 2),
    }
    write_evidence("f5-silver-killed.json", json.dumps(evidence, indent=2, default=str))


# ---------------------------------------------------------------------------------------- F10


def _bad_specs(directory: Path) -> Path:
    """A copy of specs.py whose policies step lower-cases status: a plausible bad deploy."""
    source = (REPO_ROOT / "processing" / "silver" / "specs.py").read_text(encoding="utf-8")
    start = source.index("def policies(")
    good = 'F.upper(F.trim("status")).alias("status")'
    position = source.index(good, start)
    bad = source[:position] + 'F.lower(F.trim("status")).alias("status")' + source[position + len(good) :]
    path = directory / "specs.py"
    path.write_text(bad, encoding="utf-8")
    return path


def test_f10_bad_transformation_is_blocked_by_the_gold_gate(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    started = datetime.now(UTC)
    baseline = bs.state(env, P, silver="policies", gold=GOLD)
    gold_before, silver_before = baseline["gold"][GOLD], baseline["silver"]["policies"]
    assert gold_before["exists"], "the baseline Gold publish is missing"
    # The bad run leaves stale OPEN quarantine rows (the M5 limit below), so after it every policy
    # id is "quarantined": the number of source rows missing from Silver is what must not change.
    missing_before = bs.compare_policies(silver_before)["missing_count"]

    workdir = Path(tempfile.mkdtemp(prefix="edl-chaos-f10-"))
    try:
        bad_specs = _bad_specs(workdir)
        mount = [(bad_specs.as_posix(), "/opt/edl/processing/silver/specs.py")]
        code, lines, err = bs.silver_build(env, P, "policies", full=True, mounts=mount)
        assert code == 0, err
        bad_run = _last(lines)
    finally:
        shutil.rmtree(workdir, ignore_errors=True)
    assert bad_run["status"] == "COMMITTED" and bad_run["rows_quarantined"] > 0, bad_run
    assert bad_run["error_rate"] > 0.05, bad_run

    # The gate reads the latest Silver run of each input: policies is over 5%, so Gold stops.
    code, lines, err = bs.gold_build(env, P, GOLD)
    blocked = _last(lines)
    assert code == 1 and blocked["status"] == "BLOCKED", (code, lines, err)
    assert "policies" in blocked["error"], blocked
    during = bs.state(env, P, silver="policies", gold=GOLD)
    gold_during, silver_during = during["gold"][GOLD], during["silver"]["policies"]
    assert gold_during["current_snapshot"] == gold_before["current_snapshot"]
    assert gold_during["checksum"] == gold_before["checksum"]
    # Every row failed POL-003, so the MERGE had nothing to write: Silver kept its good rows.
    assert silver_during["checksum"] == silver_before["checksum"]

    # Recovery: the good code (the repository's file), a full Silver rebuild, then Gold again.
    code, lines, err = bs.silver_build(env, P, "policies", full=True)
    assert code == 0, err
    good_run = _last(lines)
    # The seed may hold a few dirty rows; the baseline Gold publish proved they are under the gate.
    assert good_run["status"] == "COMMITTED" and good_run["error_rate"] <= 0.05, good_run
    code, lines, err = bs.gold_build(env, P, GOLD)
    published = _last(lines)
    assert code == 0 and published["status"] == "PUBLISHED", (code, lines, err)
    after = bs.state(env, P, silver="policies", gold=GOLD)
    gold_after, silver_after = after["gold"][GOLD], after["silver"]["policies"]
    assert gold_after["checksum"] == gold_before["checksum"] and gold_after["count"] == gold_before["count"]
    assert gold_after["current_snapshot"] != gold_before["current_snapshot"]
    comparison = _assert_source_equals_silver(silver_after)
    assert comparison["missing_count"] == missing_before, (comparison, missing_before)
    memory = check_memory("F10 after recovery")
    evidence = {
        "scenario": "F10 bad Silver transformation (policies status lower-cased) blocked by the Gold DQ gate",
        "started_at": started.isoformat(timespec="seconds"),
        "bad_silver_run": {
            k: bad_run.get(k) for k in ("run_id", "rows_read", "rows_loaded", "rows_quarantined", "error_rate")
        },
        "gold_publish_with_bad_input": blocked,
        "gold_during": {"snapshot": gold_during["current_snapshot"], "checksum": gold_during["checksum"]},
        "silver_kept_good_rows": silver_during["checksum"] == silver_before["checksum"],
        "good_silver_run": {k: good_run.get(k) for k in ("run_id", "rows_loaded", "rows_quarantined", "error_rate")},
        "gold_after_recovery": {
            "snapshot_before": gold_before["current_snapshot"],
            "snapshot_after": gold_after["current_snapshot"],
            "rows": gold_after["count"],
            "checksum_unchanged": gold_after["checksum"] == gold_before["checksum"],
        },
        "quarantine_policies": {"before": silver_before["quarantine"], "after": silver_after["quarantine"]},
        "source_vs_silver": comparison,
        "edl_chaos_memory_gib": round(memory / GiB, 2),
    }
    write_evidence("f10-bad-transformation.json", json.dumps(evidence, indent=2, default=str))


# ---------------------------------------------------------------------------------------- F8


def _bronze_columns(key: str) -> list[str]:
    from ingestion import sources
    from ingestion.objectstore import S3ObjectStore

    sources.load_env()
    return pq.read_schema(io.BytesIO(S3ObjectStore.bronze_from_env().get(key))).names


def _restore_policies_table(env: dict[str, str]) -> None:
    """Put the source back as the contract describes it (rename back, drop the extra column)."""
    with bs.policy_superuser(env) as conn:
        names = {
            row[0]
            for row in conn.execute(
                "SELECT column_name FROM information_schema.columns WHERE table_name = 'policies'"
            ).fetchall()
        }
        if "billing_cycle" in names and "billing_frequency" not in names:
            conn.execute("ALTER TABLE policies RENAME COLUMN billing_cycle TO billing_frequency")
        if "loyalty_tier" in names:
            conn.execute("ALTER TABLE policies DROP COLUMN loyalty_tier")


def _drift_alert(env: dict[str, str], name: str) -> dict[str, Any]:
    return wait_for_firing_alert(env, name, {"entity": "policies"}, timeout=300)


def test_f8_schema_drift_at_the_source(chaos_env: dict[str, str]) -> None:
    env = chaos_env
    started = datetime.now(UTC)
    observed: dict[str, Any] = {}
    try:
        # 1. Additive: a new column. The batch goes on, without it; info alert.
        with bs.policy_superuser(env) as conn:
            conn.execute("ALTER TABLE policies ADD COLUMN loyalty_tier text")
        cdc.create_policies(env, 3, first_customer=700)
        code, additive = bs.extract(env, "policy.policies")
        assert code == 0 and additive["status"] == "COMMITTED" and additive["rows"] >= 3, additive
        columns = _bronze_columns(additive["files"][0])
        assert "loyalty_tier" not in columns and "billing_frequency" in columns
        unmapped = _drift_alert(env, "SchemaDriftUnmappedColumn")
        # Silver takes the additive batch as usual (the extra column never reached Bronze).
        code, lines, err = bs.silver_build(env, P, "policies")
        assert code == 0 and _last(lines)["status"] == "COMMITTED", (code, lines, err)
        observed["additive"] = {"batch": additive["batch_id"], "rows": additive["rows"], "alert": unmapped["labels"]}

        # 2. Breaking: a required column renamed. Policies sold before the rename wait at the source.
        held = cdc.create_policies(env, 3, first_customer=710)
        with bs.policy_superuser(env) as conn:
            conn.execute("ALTER TABLE policies RENAME COLUMN billing_frequency TO billing_cycle")
        watermark_before = bs.watermark("policy", "policies")
        code, breaking = bs.extract(env, "policy.policies")
        assert code == 1 and breaking["status"] == "FAILED", breaking
        assert "SchemaDriftError" in breaking["error"] and "billing_frequency removed" in breaking["error"]
        failed_batch = bs.batches("policy", "policies")[-1]
        assert failed_batch["status"] == "FAILED" and "SchemaDriftError" in (failed_batch["error"] or "")
        assert bs.watermark("policy", "policies") == watermark_before
        critical = _drift_alert(env, "SchemaDriftBreaking")
        write_evidence(
            "schema-drift-breaking-alert.txt",
            alert_evidence_text(
                critical, context="M6 F8: policies.billing_frequency renamed at the source (edl-chaos)"
            ),
        )
        # Silver gets nothing new: no committed batch is pending, so the build skips.
        code, lines, err = bs.silver_build(env, P, "policies")
        assert code == 0, err
        skipped = _last(lines)
        assert skipped["status"] == "SKIPPED", skipped
        silver_held = _policies(env)
        held_in_silver = sorted(set(held) & {row[0] for row in silver_held["rows"]})
        assert held_in_silver == [], "policies sold before the break must not reach Silver yet"
        observed["breaking"] = {
            "error": breaking["error"],
            "failed_batch": {k: failed_batch[k] for k in ("batch_id", "status", "window_start", "window_end")},
            "watermark_unchanged": str(watermark_before),
            "alert": critical["labels"],
            "silver_build": skipped["status"],
            "policies_held_at_source": held,
        }
    finally:
        # 3. Recovery: the source matches the contract again (in production: the contract is updated).
        _restore_policies_table(env)

    code, recovered = bs.extract(env, "policy.policies")
    assert code == 0 and recovered["status"] == "COMMITTED" and recovered["rows"] >= 3, recovered
    wait_until(
        lambda: (
            find_firing_alert(env, "SchemaDriftBreaking", {"entity": "policies"}) is None
            and find_firing_alert(env, "SchemaDriftUnmappedColumn", {"entity": "policies"}) is None
        ),
        timeout=300,
        interval=10,
        message="the schema drift alerts did not clear",
    )
    code, lines, err = bs.silver_build(env, P, "policies")
    assert code == 0, err
    assert _last(lines)["status"] == "COMMITTED"
    silver_after = _policies(env)
    assert set(held) <= {row[0] for row in silver_after["rows"]}
    comparison = _assert_source_equals_silver(silver_after)
    memory = check_memory("F8 after recovery")
    evidence = {
        "scenario": "F8 schema drift at the source: column added, then a required column renamed",
        "started_at": started.isoformat(timespec="seconds"),
        **observed,
        "recovery": {
            "batch": recovered["batch_id"],
            "rows": recovered["rows"],
            "window_start": recovered["window_start"],
            "alerts_cleared": True,
        },
        "source_vs_silver": comparison,
        "edl_chaos_memory_gib": round(memory / GiB, 2),
    }
    write_evidence("f8-schema-drift.json", json.dumps(evidence, indent=2, default=str))
