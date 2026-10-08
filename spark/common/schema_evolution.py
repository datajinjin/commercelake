"""Schema-evolution planning for Silver (pure)."""
from __future__ import annotations

import re
from collections.abc import Iterable
from dataclasses import dataclass, field

_IDENT = re.compile(r"^[a-z_][a-z0-9_]{0,62}$")


@dataclass
class SchemaPlan:
    add: list[str] = field(default_factory=list)          # propagate as new STRING columns
    quarantine: list[str] = field(default_factory=list)   # held back pending classification
    rejected: list[str] = field(default_factory=list)     # not a safe SQL identifier
    missing: list[str] = field(default_factory=list)      # declared but not observed (never dropped)


def plan_schema_evolution(declared: Iterable[str], already_evolved: Iterable[str], observed: Iterable[str],
                          restricted: bool) -> SchemaPlan:
    """Decide what to do with columns seen in CDC payloads.

    * New columns on normal tables are added to Silver as STRING (additive, never breaking).
    * New columns on PII-restricted tables are quarantined: an unclassified column could be
      PII, so it must not flow into Silver until the policy is updated.
    * Columns are never dropped: Iceberg keeps historical values; missing ones are reported.
    """
    declared_set, evolved_set = set(declared), set(already_evolved)
    observed_set = set(observed)
    plan = SchemaPlan()
    for col in sorted(observed_set - declared_set - evolved_set):
        if not _IDENT.match(col):
            plan.rejected.append(col)
        elif restricted:
            plan.quarantine.append(col)
        else:
            plan.add.append(col)
    plan.missing = sorted(declared_set - observed_set) if observed_set else []
    return plan
