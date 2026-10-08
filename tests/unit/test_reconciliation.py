from decimal import Decimal

import pytest

from quality.reconciliation import (
    ConsistencyState,
    OrderSnapshot,
    PaymentRecord,
    PaymentSummary,
    classify,
    reference_time_ms,
    summarize_payments,
)

G = 60_000
REF = 10_000_000


def o(status, ts=REF - 1_000, total="50.00"):
    return OrderSnapshot(1, status, Decimal(total), ts)


def p(status="SUCCEEDED", amount="50.00", ts=REF - 1_000, pid=1):
    return PaymentRecord(pid, 1, status, Decimal(amount), ts)


@pytest.mark.parametrize("order,payments,expected", [
    (o("CREATED"), [], ("CONSISTENT", "ok")),
    (o("CREATED"), [p("FAILED")], ("CONSISTENT", "ok")),
    (o("PAID"), [p()], ("CONSISTENT", "ok")),
    (o("SHIPPED"), [p()], ("CONSISTENT", "ok")),
    (o("COMPLETED"), [p("FAILED", pid=1), p(pid=2)], ("CONSISTENT", "ok")),
    (o("PAID"), [p(pid=1), p(pid=2)], ("VIOLATION", "duplicate_charge")),
    (o("PAID"), [p(amount="51.00")], ("VIOLATION", "amount_mismatch")),
    (o("PAID"), [], ("PENDING", "payment_not_arrived")),
    (o("PAID", ts=REF - G - 1), [], ("VIOLATION", "payment_missing")),
    (o("PAID"), [p("REFUNDED")], ("PENDING", "payment_not_arrived")),
    (o("CANCELLED"), [p("REFUNDED")], ("CONSISTENT", "ok")),
    (o("CANCELLED"), [p()], ("PENDING", "refund_pending")),
    (o("CANCELLED", ts=REF - G - 1), [p()], ("VIOLATION", "cancelled_but_charged")),
    (None, [], ("CONSISTENT", "no_data")),
    (o("WEIRD"), [], ("VIOLATION", "unknown_status:WEIRD")),
])
def test_decision_table(order, payments, expected):
    v = classify(order, summarize_payments(payments), REF, G)
    assert (v.state.value, v.reason) == expected


def test_summary():
    s = summarize_payments([p("FAILED", ts=5, pid=1), p(ts=9, pid=2)])
    assert s == PaymentSummary(total_count=2, succeeded_count=1, succeeded_amount=Decimal("50.00"),
                               first_payment_ts_ms=5, first_succeeded_ts_ms=9)


def test_reference_time_is_min_of_watermarks():
    assert reference_time_ms(5, 3, None) == 3
    assert reference_time_ms(None) is None


def test_states_are_exactly_three():
    assert {s.value for s in ConsistencyState} == {"PENDING", "CONSISTENT", "VIOLATION"}


def test_spark_sql_covers_every_reason():
    from quality.consistency_job import consistency_sql

    sql = consistency_sql(G)
    for reason in ["order_not_arrived", "orphan_payment", "payment_not_arrived", "payment_missing",
                   "duplicate_charge", "amount_mismatch", "order_update_pending", "charged_but_order_not_paid",
                   "refund_pending", "cancelled_but_charged", "unknown_status"]:
        assert reason in sql
