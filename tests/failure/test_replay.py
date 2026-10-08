"""Scenarios 5+6: backfill/replay and idempotency."""
import random

from spark.common.cdc_logic import apply_events


def _stream(ev, n_orders=30, seed=1):
    rng = random.Random(seed)
    events, lsn = [], 100
    flow = ["CREATED", "PAID", "SHIPPED", "COMPLETED"]
    for oid in range(1, n_orders + 1):
        prev = None
        for status in flow[: rng.randint(1, 4)]:
            lsn += rng.randint(1, 5)
            events.append(ev("c" if prev is None else "u", lsn, order_id=oid, status=status, before_status=prev))
            prev = status
        if rng.random() < 0.2:
            lsn += 1
            events.append(ev("d", lsn, order_id=oid, status=prev))
    return events


def test_full_replay_equals_incremental(ev):
    events = _stream(ev)
    incremental = {}
    for i in range(0, len(events), 7):  # micro-batches
        apply_events(events[i:i + 7], incremental)
    assert apply_events(events) == incremental


def test_replaying_same_bronze_twice_is_idempotent(ev):
    events = _stream(ev)
    first = apply_events(events)
    second = apply_events(events, dict(first))
    assert first == second


def test_replay_with_overlap_and_shuffle(ev):
    events = _stream(ev, seed=7)
    state = apply_events(events[: len(events) // 2])
    overlap = events[len(events) // 3:]  # re-reads part of the first window
    random.Random(3).shuffle(overlap)
    apply_events(overlap, state)
    assert state == apply_events(events)
