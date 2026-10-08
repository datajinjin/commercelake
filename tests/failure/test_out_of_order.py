"""Scenario 2: out-of-order / stale LSN events must never overwrite newer state."""
import itertools

from spark.common.cdc_logic import apply_events, latest_per_key


def _lifecycle(ev):
    return [ev("c", 10, status="CREATED"),
            ev("u", 20, status="PAID", before_status="CREATED"),
            ev("u", 30, status="SHIPPED", before_status="PAID"),
            ev("u", 40, status="COMPLETED", before_status="SHIPPED")]


def test_every_arrival_order_converges_to_max_lsn(ev):
    events = _lifecycle(ev)
    results = {apply_events(list(p))[(1,)].values["status"] for p in itertools.permutations(events)}
    assert results == {"COMPLETED"}


def test_stale_event_after_newer_is_rejected(ev):
    state = apply_events(_lifecycle(ev))
    apply_events([ev("u", 20, status="PAID", before_status="CREATED")], state)
    assert state[(1,)].values["status"] == "COMPLETED" and state[(1,)].lsn == 40


def test_batch_latest_per_key_is_order_independent(ev):
    events = _lifecycle(ev)
    for perm in itertools.permutations(events):
        assert latest_per_key(perm)[(1,)].lsn == 40


def test_independent_keys_do_not_interfere(ev):
    events = [ev("c", 10, order_id=1), ev("c", 11, order_id=2),
              ev("u", 25, order_id=2, status="CANCELLED"), ev("u", 12, order_id=1, status="PAID")]
    state = apply_events(reversed(events))
    assert state[(1,)].values["status"] == "PAID"
    assert state[(2,)].values["status"] == "CANCELLED"
