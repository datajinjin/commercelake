"""Scenario 1: duplicate CDC events (at-least-once redelivery / re-published records)."""
from spark.common.cdc_logic import apply_events, latest_per_key


def test_duplicate_event_has_same_id(ev):
    a, b = ev("u", 20, status="PAID", offset=5), ev("u", 20, status="PAID", offset=900)
    assert a.event_id == b.event_id  # offset differs, identity does not


def test_duplicates_do_not_change_state(ev):
    events = [ev("c", 10), ev("u", 20, status="PAID")]
    once = apply_events(events)
    many = apply_events(events + events + [events[1]] * 5)
    assert once == many


def test_duplicate_of_older_event_after_newer_is_ignored(ev):
    state = apply_events([ev("c", 10), ev("u", 20, status="PAID"), ev("c", 10)])
    assert state[(1,)].values["status"] == "PAID"


def test_batch_formulation_matches_sequential(ev):
    events = [ev("c", 10), ev("u", 20, status="PAID"), ev("u", 20, status="PAID", offset=99)]
    batch = latest_per_key(events)[(1,)]
    seq = apply_events(events)[(1,)]
    assert (batch.lsn, dict(batch.payload)) == (seq.lsn, dict(seq.values))
