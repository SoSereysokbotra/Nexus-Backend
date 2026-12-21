"""The email rule is written in three places; they must stay the same (CUS-002, spec 4.2)."""

from __future__ import annotations

import re
from pathlib import Path

import yaml

from generator.simulate import CUS002_EMAIL

REPO_ROOT = Path(__file__).resolve().parents[3]
JAVA_RULE = (
    REPO_ROOT / "services/customer-service/src/main/java/com/nexus/datalake/customer/api/CustomerEmailFormat.java"
)


def _cus_002() -> str:
    document = yaml.safe_load((REPO_ROOT / "data-quality/rules/customers.yaml").read_text(encoding="utf-8"))
    rules = document["rules"] if isinstance(document, dict) else document
    return next(rule["pattern"] for rule in rules if rule["id"] == "CUS-002")


def test_simulator_uses_the_cus_002_pattern() -> None:
    assert CUS002_EMAIL.pattern == _cus_002()


def test_customer_service_v2_uses_the_cus_002_pattern() -> None:
    literal = re.search(r'REGEX = "(.*)";', JAVA_RULE.read_text(encoding="utf-8"))
    assert literal is not None
    assert literal.group(1).replace("\\\\", "\\") == _cus_002()
