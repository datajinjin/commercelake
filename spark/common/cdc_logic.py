"""Reference semantics for applying Debezium CDC events (pure Python, no Spark).

The Spark jobs implement exactly these rules at scale; the unit/failure tests pin them here.

Rules
-----
1. event_id = sha256("{table}|{lsn}|{op}|{kafka_key_json}") -> identical for a re-published
   duplicate, so duplicates are dropped by id.
2. A row keeps the version with the highest source LSN. An event is applied only if its LSN is
   strictly greater than the stored one. Therefore the final state is the max-LSN event per
   key, independent of arrival order (commutative) and of how often events are replayed
   (idempotent).
3. DELETE produces a tombstone row (is_deleted=True) that keeps its LSN, so a stale
   INSERT/UPDATE delivered after the delete cannot resurrect the row. A genuinely newer
   INSERT (higher LSN) can.
"""
from __future__ import annotations

import hashlib
import json
from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from typing import Any

SUPPORTED_OPS = frozenset({"c", "u", "d", "r"})  # r = snapshot read


@dataclass(frozen=True)
class CdcEvent:
    source_table: str
    op: str
    lsn: int
    source_ts_ms: int
    key_json: str
    before: Mapping[str, Any] | None
    after: Mapping[str, Any] | None
    kafka_partition: int = -1
    kafka_offset: int = -1

    @property
    def event_id(self) -> str:
        return compute_event_id(self.source_table, self.lsn, self.op, self.key_json)

    @property
    def key(self) -> tuple:
        return tuple(_unwrap(json.loads(self.key_json)).values())

    @property
    def payload(self) -> Mapping[str, Any]:
        return (self.after if self.after is not None else self.before) or {}


def compute_event_id(source_table: str, lsn: int, op: str, key_json: str) -> str:
    return hashlib.sha256(f"{source_table}|{lsn}|{op}|{key_json}".encode()).hexdigest()


def _unwrap(obj: Any) -> Any:
    """Accept both schemaless JSON and the {"schema":..., "payload":...} envelope."""
    if isinstance(obj, dict) and "payload" in obj and "schema" in obj:
        return obj["payload"]
    return obj


def parse_debezium_message(key_raw: str | None, value_raw: str | None,
                           kafka_partition: int = -1, kafka_offset: int = -1) -> CdcEvent | None:
    """Parse one Kafka record. Returns None for tombstones (null value)."""
    if value_raw is None:
        return None
    value = _unwrap(json.loads(value_raw))
    op = value["op"]
    if op not in SUPPORTED_OPS:
        raise ValueError(f"unsupported Debezium op {op!r}")
    source = value["source"]
    key_obj = _unwrap(json.loads(key_raw)) if key_raw else {}
    # Keep the raw key text when unwrapped == raw, mirroring the Spark job which hashes the raw key.
    key_json = key_raw if key_raw and json.loads(key_raw) == key_obj else json.dumps(key_obj, separators=(",", ":"))
    return CdcEvent(
        source_table=source["table"],
        op=op,
        lsn=int(source["lsn"]),
        source_ts_ms=int(source["ts_ms"]),
        key_json=key_json,
        before=value.get("before"),
        after=value.get("after"),
        kafka_partition=kafka_partition,
        kafka_offset=kafka_offset,
    )


@dataclass(frozen=True)
class RowState:
    values: Mapping[str, Any]
    lsn: int
    is_deleted: bool
    event_id: str


def apply_event(state: dict[tuple, RowState], event: CdcEvent) -> bool:
    """Apply one event in place. Returns True if the state changed."""
    current = state.get(event.key)
    if current is not None and event.lsn <= current.lsn:
        return False  # duplicate (==) or stale (<): ignore
    state[event.key] = RowState(
        values=dict(event.payload),
        lsn=event.lsn,
        is_deleted=event.op == "d",
        event_id=event.event_id,
    )
    return True


def apply_events(events: Iterable[CdcEvent], state: dict[tuple, RowState] | None = None) -> dict[tuple, RowState]:
    state = {} if state is None else state
    seen: set[str] = set()
    for ev in events:
        if ev.event_id in seen:
            continue
        seen.add(ev.event_id)
        apply_event(state, ev)
    return state


def latest_per_key(events: Iterable[CdcEvent]) -> dict[tuple, CdcEvent]:
    """Batch formulation used by Spark: keep max (lsn, kafka_offset) per key."""
    best: dict[tuple, CdcEvent] = {}
    for ev in events:
        cur = best.get(ev.key)
        if cur is None or (ev.lsn, ev.kafka_offset) > (cur.lsn, cur.kafka_offset):
            best[ev.key] = ev
    return best


def live_rows(state: Mapping[tuple, RowState]) -> dict[tuple, Mapping[str, Any]]:
    return {k: v.values for k, v in state.items() if not v.is_deleted}
