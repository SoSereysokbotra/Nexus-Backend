"""The DQ results against the generator's ground-truth manifest (spec §4.6.6, §14).

The generator records what it injected and what should happen to it; Silver records what it
found. This test joins the two: for every defect whose expected handling names a rule, the
rule's `failed_count` in `platform_meta.dq_results` must cover the injected rows.

Needs the generator data, Silver built against it, and platform_meta:

    uv run python -m generator seed
    docker compose --profile spark,catalog,lake run --rm spark \\
        /opt/edl/processing/silver/build.py --tables all
    uv run pytest -m integration tests/integration/processing/test_defect_manifest.py

The manifest is read from `data/generator/manifests/` (git-ignored): the newest `-seed.jsonl`.
Without one there is nothing to compare against, so the test skips rather than pass.

Two exclusions, both by design (§4.6.6):

* a missing email is *valid* — the email is optional, so the catalog has no rule that rejects
  it, and only CUS-002's exact count (below) shows the injected bad addresses are all caught;
* the orphaned policies are counted by POL-004, which is a warning rule (§8.3). Its count is a
  lower bound: quarantining a customer also orphans that customer's otherwise valid policies.
"""

from __future__ import annotations

import json
import math
import re
from collections import Counter
from pathlib import Path

import pytest

from generator.world import DEFECT_EXPECTATIONS
from ingestion import contracts
from ingestion.metadata.store import MetadataStore
from processing.common.dq import rules as dq_rules

pytestmark = pytest.mark.integration

REPO_ROOT = Path(__file__).resolve().parents[3]
MANIFESTS = REPO_ROOT / "data" / "generator" / "manifests"
QUARANTINE_RULE = re.compile(r"^quarantined: (?P<rule>[A-Z]{3}-\d{3})$")

# Defects without a rule id in their expectation, and the rule that handles them (§8.3).
RULE_BY_DEFECT = {"policy_orphan_customer": "POL-004"}
# Expectations that are deliberately not DQ results: normalized by the standardizer (no rule
# fails) and the optional email, which is valid.
NO_RULE = {
    "email_case_or_whitespace": "normalized in Silver, so no rule rejects it",
    "email_missing": "valid but flagged; the email is optional",
}
# How many failures above the injected count an error rule may have: none (§18 M2, ± 0). The
# generator keeps its clean values inside every rule, so an extra failure is a bug in the
# generator or in the rule, not noise.
NATURAL_MARGIN = 0.0
# A quarantined parent orphans its children, so the orphan count is a lower bound only.
LOWER_BOUND_ONLY = frozenset({"POL-004", "PAY-004"})


def seed_manifest() -> list[dict]:
    """The newest seeded manifest's defect lines; skips when the generator never ran."""
    files = sorted(MANIFESTS.glob("*-seed.jsonl"))
    if not files:
        pytest.skip(f"no seed manifest under {MANIFESTS}; run: uv run python -m generator seed")
    lines = [json.loads(line) for line in files[-1].read_text(encoding="utf-8").splitlines() if line.strip()]
    defects = [line for line in lines if line.get("type") == "defect"]
    assert defects, f"{files[-1]} recorded no defects"
    return defects


def injected_by_rule(defects: list[dict]) -> dict[str, tuple[str, int]]:
    """Injected counts per rule: {rule id: (defect, how many rows it wrote)}."""
    counts = Counter(defect["defect"] for defect in defects)
    expected: dict[str, tuple[str, int]] = {}
    for defect, count in counts.items():
        handling = DEFECT_EXPECTATIONS[defect]
        match = QUARANTINE_RULE.match(handling)
        rule_id = match["rule"] if match else RULE_BY_DEFECT.get(defect)
        if rule_id is None:
            continue
        expected[rule_id] = (defect, count)
    return expected


def contract_for(rule_id: str, rule_entity: dict[str, str]) -> str:
    """The Silver run's entity name (``crm.customers``) for a rule (``CUS-002``)."""
    entity = rule_entity[rule_id]
    for name, contract in contracts.load_all().items():
        if contract.source_entity == entity:
            return name
    raise AssertionError(f"no contract for rule {rule_id} (entity {entity!r})")


def test_every_injected_defect_is_counted_where_the_generator_says_it_will_be():
    defects = seed_manifest()
    expected = injected_by_rule(defects)
    handled = {defect for defect, _ in expected.values()} | set(NO_RULE)
    assert handled == set(DEFECT_EXPECTATIONS), "the manifest and the expectations disagree"
    assert set(NO_RULE).isdisjoint(defect for defect, _ in expected.values()), "a defect with a rule cannot be exempt"

    catalog = {rule.id: rule for rules in dq_rules.load_all().values() for rule in rules}
    rule_entity = {rule_id: rule.entity for rule_id, rule in catalog.items()}

    results = {}
    with MetadataStore() as store:
        runs: dict[str, str] = {}
        for rule_id in expected:
            name = contract_for(rule_id, rule_entity)
            if name not in runs:
                run = store.latest_silver_run(name)
                assert run is not None, f"{name}: no COMMITTED Silver run; build Silver first"
                runs[name] = run.run_id
            found = store.dq_results(runs[name]).get(rule_id)
            assert found is not None, f"{rule_id} has no dq_results row in run {runs[name]}"
            results[rule_id] = found

    problems = []
    for rule_id, (defect, injected) in sorted(expected.items()):
        found = results[rule_id]
        wanted = "warn" if rule_id in LOWER_BOUND_ONLY else "error"
        if found.severity != wanted:
            problems.append(f"{rule_id} is {found.severity}, but its defects are {wanted} (§4.6.6)")
        if found.failed < injected:
            problems.append(f"{rule_id} ({defect}): {found.failed} failed of {injected} injected")
        allowed = injected + math.ceil(injected * NATURAL_MARGIN)
        if rule_id not in LOWER_BOUND_ONLY and found.failed > allowed:
            extra = allowed - injected
            problems.append(f"{rule_id} ({defect}): {found.failed} failed, over {injected} injected + {extra} natural")
    assert not problems, "\n".join(problems)
