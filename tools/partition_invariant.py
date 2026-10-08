"""Pure checker for the Kafka per-key ordering invariant.

Invariant: all CDC events for the same aggregate key are in ONE partition, and within that
partition the source LSN increases with the Kafka offset (Kafka order == commit order).
Re-published duplicates (same LSN) and stale replays (lower LSN) are reported separately:
Kafka alone cannot prevent them; Silver must tolerate them.
"""
from __future__ import annotations

import json
from collections import defaultdict
from dataclasses import dataclass, field


@dataclass(frozen=True)
class KeyObservation:
    key: str
    partition: int
    offset: int
    lsn: int | None = None
    label: str | None = None  # e.g. "u CREATED->PAID"


@dataclass
class InvariantReport:
    records: int = 0
    keys: int = 0
    key_fields: set[str] = field(default_factory=set)
    multi_partition_keys: dict[str, set[int]] = field(default_factory=dict)
    duplicate_lsn_keys: list[str] = field(default_factory=list)
    lsn_regression_keys: list[str] = field(default_factory=list)

    @property
    def partition_invariant_ok(self) -> bool:
        return not self.multi_partition_keys

    @property
    def clean(self) -> bool:
        return self.partition_invariant_ok and not self.duplicate_lsn_keys and not self.lsn_regression_keys


def check_partition_invariant(records) -> InvariantReport:
    report = InvariantReport()
    by_key: dict[str, list[KeyObservation]] = defaultdict(list)
    for rec in records:
        report.records += 1
        by_key[rec.key].append(rec)
        try:
            parsed = json.loads(rec.key)
            if isinstance(parsed, dict):
                report.key_fields.update(parsed.get("payload", parsed).keys())
        except (TypeError, ValueError):
            pass
    report.keys = len(by_key)
    for key, obs in by_key.items():
        partitions = {o.partition for o in obs}
        if len(partitions) > 1:
            report.multi_partition_keys[key] = partitions
            continue
        ordered = sorted(obs, key=lambda o: o.offset)
        lsns = [o.lsn for o in ordered if o.lsn is not None]
        if len(set(lsns)) < len(lsns):
            report.duplicate_lsn_keys.append(key)
        max_seen = None
        for lsn in lsns:
            if max_seen is not None and lsn < max_seen:
                report.lsn_regression_keys.append(key)
                break
            max_seen = lsn if max_seen is None else max(max_seen, lsn)
    return report
