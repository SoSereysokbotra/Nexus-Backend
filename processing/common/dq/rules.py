"""The data-quality rule catalog (spec §8.1, §8.2, ADR-009).

Rules live in ``data-quality/rules/<entity>.yaml`` as a list. Each one has an ``id``, the
``entity``, a ``check``, the columns it looks at, a ``severity`` and a description. This
module only reads and validates them; running them against a DataFrame is
:mod:`processing.common.dq.engine`, so a rule file can be reviewed and tested without Spark.

    - id: CUS-002
      entity: customers
      check: regex
      columns: [email]
      pattern: '^[^@\\s]+@[^@\\s]+\\.[^@\\s]+$'
      allow_null: true
      severity: error
      description: Email must be a valid address after normalization

Checks:

| check | needs | passes when |
|---|---|---|
| `not_null` | `columns` | every named column is not null |
| `regex` | `columns`, `pattern` | every value matches (null passes with `allow_null`) |
| `expr` | `expression` | the SQL expression is true for the row |
| `unique` | `columns` | the combination appears once (a table-level count, not per row) |
| `exists_in` | `columns`, `table`, `key` | the value exists in `table.key` (a reference check) |

A counted check (`unique`, `exists_in`) can take a ``where``: a SQL condition that limits the
rows it looks at (``where: NOT _is_deleted`` for "among live customers").
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

import yaml

REPO_ROOT = Path(__file__).resolve().parents[3]
RULES_DIR = REPO_ROOT / "data-quality" / "rules"

CHECKS = ("not_null", "regex", "expr", "unique", "exists_in")
SEVERITIES = ("error", "warn")
# `error` rejects the record (quarantine); `warn` counts it and lets it through (§8.1).
RULE_ID = re.compile(r"^[A-Z]{3}-\d{3}$")


class RuleError(ValueError):
    """A rule file is missing or invalid; the message names the file and the rule."""


@dataclass(frozen=True)
class Rule:
    id: str
    entity: str
    check: str
    severity: str
    description: str
    columns: tuple[str, ...] = ()
    pattern: str | None = None
    expression: str | None = None
    table: str | None = None
    key: str | None = None
    allow_null: bool = False
    where: str | None = None
    extra: dict[str, Any] = field(default_factory=dict)

    @property
    def is_error(self) -> bool:
        return self.severity == "error"

    @property
    def is_row_level(self) -> bool:
        """`not_null`, `regex` and `expr` judge one row; `unique` and `exists_in` are counts."""
        return self.check in ("not_null", "regex", "expr")


def load(path: Path) -> list[Rule]:
    """Validate one rule file and return its rules, in file order."""
    try:
        raw: Any = yaml.safe_load(path.read_text(encoding="utf-8"))
    except yaml.YAMLError as err:
        raise RuleError(f"{path}: not valid YAML: {err}") from err
    if not isinstance(raw, list) or not raw:
        raise RuleError(f"{path}: a rule file must be a non-empty list")
    rules: list[Rule] = []
    seen: set[str] = set()
    for entry in raw:
        rule = _parse(path, entry)
        if rule.id in seen:
            raise RuleError(f"{path}: rule {rule.id} appears twice")
        seen.add(rule.id)
        rules.append(rule)
    return rules


def _parse(path: Path, entry: Any) -> Rule:
    if not isinstance(entry, dict):
        raise RuleError(f"{path}: every rule must be a mapping, got {entry!r}")
    rule_id = entry.get("id")
    if not isinstance(rule_id, str) or not RULE_ID.match(rule_id):
        raise RuleError(f"{path}: invalid rule id {rule_id!r} (three letters, a dash, three digits)")
    where = f"{path}: {rule_id}"

    entity = entry.get("entity")
    if not isinstance(entity, str) or not entity:
        raise RuleError(f"{where}: 'entity' is required")
    check = entry.get("check")
    if check not in CHECKS:
        raise RuleError(f"{where}: 'check' must be one of {', '.join(CHECKS)}, not {check!r}")
    severity = entry.get("severity")
    if severity not in SEVERITIES:
        raise RuleError(f"{where}: 'severity' must be error or warn, not {severity!r}")
    description = entry.get("description")
    if not isinstance(description, str) or not description:
        raise RuleError(f"{where}: 'description' is required")

    columns = entry.get("columns", [])
    if isinstance(columns, str):
        columns = [columns]
    if not isinstance(columns, list) or any(not isinstance(name, str) for name in columns):
        raise RuleError(f"{where}: 'columns' must be a list of column names")
    column = entry.get("column")
    if isinstance(column, str) and column not in columns:
        columns = [*columns, column]

    if check in ("not_null", "regex") and not columns:
        raise RuleError(f"{where}: check {check} needs 'columns'")
    if check == "regex" and not isinstance(entry.get("pattern"), str):
        raise RuleError(f"{where}: check regex needs 'pattern'")
    if check == "expr" and not isinstance(entry.get("expression"), str):
        raise RuleError(f"{where}: check expr needs 'expression'")
    if check == "exists_in" and (
        not columns or not isinstance(entry.get("table"), str) or not isinstance(entry.get("key"), str)
    ):
        raise RuleError(f"{where}: check exists_in needs 'columns', 'table' and 'key'")
    allow_null = entry.get("allow_null", False)
    if not isinstance(allow_null, bool):
        raise RuleError(f"{where}: 'allow_null' must be true or false")
    scope = entry.get("where")
    if scope is not None:
        if not isinstance(scope, str) or not scope.strip():
            raise RuleError(f"{where}: 'where' must be a SQL condition")
        if check not in ("unique", "exists_in"):
            raise RuleError(f"{where}: 'where' applies to unique and exists_in only; use an expr check")

    known = {
        "id",
        "entity",
        "check",
        "severity",
        "description",
        "columns",
        "column",
        "pattern",
        "expression",
        "table",
        "key",
        "allow_null",
        "where",
    }
    return Rule(
        id=rule_id,
        entity=entity,
        check=check,
        severity=severity,
        description=description,
        columns=tuple(columns),
        pattern=entry.get("pattern"),
        expression=entry.get("expression"),
        table=entry.get("table"),
        key=entry.get("key"),
        allow_null=allow_null,
        where=scope.strip() if isinstance(scope, str) else None,
        extra={key: value for key, value in entry.items() if key not in known},
    )


def load_all(directory: Path = RULES_DIR) -> dict[str, list[Rule]]:
    """Every rule file in ``directory``, keyed by entity, in file-name order."""
    if not directory.is_dir():
        raise RuleError(f"no rule directory at {directory}")
    rules: dict[str, list[Rule]] = {}
    for path in sorted(directory.glob("*.yaml")):
        for rule in load(path):
            rules.setdefault(rule.entity, []).append(rule)
    return rules


def for_entity(entity: str, directory: Path = RULES_DIR) -> list[Rule]:
    """The rules of one entity (``customers``), or an error naming what exists."""
    should_be = _entity_of(entity)
    rules = load_all(directory)
    if should_be not in rules:
        raise RuleError(f"no rules for {should_be!r}; the catalog has {sorted(rules)}")
    return rules[should_be]


def _entity_of(entity: str) -> str:
    """``crm.customers`` and ``customers`` mean the same rule file: the entity name."""
    return entity.rsplit(".", 1)[-1]


def file_for(entity: str, directory: Path = RULES_DIR) -> Path:
    return directory / f"{_entity_of(entity)}.yaml"
