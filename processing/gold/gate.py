"""The DQ gate of spec §8.5: a broken source must not publish misleading numbers.

For every Silver input of a Gold dataset, the gate reads that entity's latest COMMITTED run
and its share of quarantined rows. If any input is over the threshold (5% by default,
configurable), the gate raises :class:`GateError` and the Gold job writes nothing.

The share is ``rows_quarantined / (rows_upserted + rows_quarantined)``: the run's evaluated
rows are exactly the rows that entered the MERGE and the rows it rejected, so no second pass
over Silver is needed. `rows_dropped` (superseded record versions) is not part of it — those
rows were never candidates for Silver, and counting them would dilute the rate.

An entity with no COMMITTED run is a gate failure too: publishing Gold on top of a table that
was never built is exactly the kind of silent number §8.5 exists to prevent.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
from typing import Protocol

from ingestion.metadata.store import SilverRun

GATE_THRESHOLD = 0.05


class GateError(RuntimeError):
    """A Silver input is over the threshold, or missing; Gold must not publish (§8.5)."""


class SilverRunReader(Protocol):
    def latest_silver_run(self, entity: str) -> SilverRun | None: ...


@dataclass(frozen=True)
class Rate:
    """One input's rejection rate, as the gate and the job report it."""

    entity: str
    run_id: str
    evaluated: int
    quarantined: int

    @property
    def rate(self) -> float:
        return 0.0 if not self.evaluated else self.quarantined / self.evaluated

    def json(self) -> dict[str, object]:
        return {
            "entity": self.entity,
            "run_id": self.run_id,
            "evaluated": self.evaluated,
            "quarantined": self.quarantined,
            "error_rate": round(self.rate, 6),
        }


def rate_of(run: SilverRun) -> Rate:
    """The run's rejection rate: rejected rows over every row the run judged (§8.5)."""
    quarantined = run.rows_quarantined or 0
    return Rate(run.entity, run.run_id, (run.rows_upserted or 0) + quarantined, quarantined)


def check(
    metadata: SilverRunReader,
    entities: Sequence[str],
    *,
    optional: Sequence[str] = (),
    threshold: float = GATE_THRESHOLD,
) -> list[Rate]:
    """Every input's rate; raises :class:`GateError` if one is over ``threshold`` or never ran.

    An ``optional`` input is judged like the others once it has run. Before that the dataset can
    do without it: policy events, until the first policy changes.
    """
    if not 0 <= threshold <= 1:
        raise ValueError(f"the gate threshold is a share between 0 and 1, not {threshold!r}")
    rates = []
    for entity in (*entities, *optional):
        run = metadata.latest_silver_run(entity)
        if run is None and entity in optional:
            continue
        if run is None:
            raise GateError(f"{entity}: no COMMITTED Silver run, so nothing to publish on; build Silver first")
        rates.append(rate_of(run))
    over = [rate for rate in rates if rate.rate > threshold]
    if over:
        detail = ", ".join(f"{rate.entity} {rate.quarantined}/{rate.evaluated} ({rate.rate:.2%})" for rate in over)
        raise GateError(f"error rate over {threshold:.2%}: {detail}; Gold is not published (§8.5)")
    return rates
