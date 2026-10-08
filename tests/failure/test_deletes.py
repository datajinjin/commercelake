"""Scenario 3: DELETE handling with tombstones."""
from spark.common.cdc_logic import apply_events, live_rows
from spark.common.pii_policy import apply_pii_policy


def test_delete_removes_row_from_live_view(ev):
    state = apply_events([ev("c", 10), ev("d", 20)])
    assert live_rows(state) == {}
    assert state[(1,)].is_deleted and state[(1,)].lsn == 20


def test_stale_update_after_delete_does_not_resurrect(ev):
    state = apply_events([ev("c", 10), ev("d", 30), ev("u", 20, status="PAID")])
    assert live_rows(state) == {}


def test_delete_arriving_before_insert(ev):
    state = apply_events([ev("d", 30), ev("c", 10)])
    assert live_rows(state) == {}


def test_newer_reinsert_after_delete_is_applied(ev):
    state = apply_events([ev("c", 10), ev("d", 20), ev("c", 30, status="CREATED")])
    assert (1,) in live_rows(state)


def test_customer_tombstone_drops_pseudonyms(hmac_key):
    row = {"customer_id": 9, "email": "a@example.com", "phone": "010-1111-2222", "full_name": "x",
           "street_address": "y", "city": "Seoul", "region": "Capital"}
    out = apply_pii_policy("customers", row, hmac_key, is_deleted=True)
    assert out["customer_id"] == 9
    assert all(v is None for k, v in out.items() if k != "customer_id")
