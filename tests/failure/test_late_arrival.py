"""Scenarios 7+8: orders/payments late arrival and permanently missing payment."""
from decimal import Decimal

from quality.reconciliation import (
    ConsistencyState,
    OrderSnapshot,
    PaymentRecord,
    classify,
    reference_time_ms,
    summarize_payments,
)

GRACE = 60_000
P, C, V = ConsistencyState.PENDING, ConsistencyState.CONSISTENT, ConsistencyState.VIOLATION


def paid(ts=1_000_000):
    return OrderSnapshot(1, "PAID", Decimal("100.00"), ts)


def pay(ts, amount="100.00", status="SUCCEEDED", pid=1):
    return PaymentRecord(pid, 1, status, Decimal(amount), ts)


def test_paid_order_payment_late_then_arrives():
    none = summarize_payments([])
    assert classify(paid(), none, 1_000_000 + 5_000, GRACE).state == P
    assert classify(paid(), summarize_payments([pay(1_020_000)]), 1_030_000, GRACE).state == C


def test_payment_permanently_missing_becomes_violation():
    v = classify(paid(), summarize_payments([]), 1_000_000 + GRACE + 1, GRACE)
    assert (v.state, v.reason) == (V, "payment_missing")


def test_boundary_is_inclusive():
    assert classify(paid(), summarize_payments([]), 1_000_000 + GRACE, GRACE).state == P


def test_payment_arrives_before_order():
    s = summarize_payments([pay(2_000_000)])
    assert classify(None, s, 2_010_000, GRACE).reason == "order_not_arrived"
    assert classify(None, s, 2_000_000 + GRACE + 1, GRACE).reason == "orphan_payment"


def test_payment_before_order_status_update():
    created = OrderSnapshot(1, "CREATED", Decimal("100.00"), 900_000)
    s = summarize_payments([pay(1_000_000)])
    assert classify(created, s, 1_010_000, GRACE).reason == "order_update_pending"
    assert classify(created, s, 1_000_000 + GRACE + 1, GRACE).reason == "charged_but_order_not_paid"


def test_pipeline_stall_does_not_create_false_violations():
    # payments stream stuck at t=1_000_500 while orders advanced far ahead
    ref = reference_time_ms(10_000_000, 1_000_500)
    assert ref == 1_000_500
    assert classify(paid(), summarize_payments([]), ref, GRACE).state == P
