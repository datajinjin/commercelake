from decimal import Decimal

from domain.lifecycle import ALLOWED_TRANSITIONS, ORDER_STATUSES, allowed_transition_pairs, is_valid_transition
from quality.oltp_gold_reconciliation import compare
from quality.rules import (
    RULES,
    RuleResult,
    check_fk,
    check_items_sum,
    check_order_totals,
    check_quantities,
    check_transitions,
    should_fail,
)


def test_order_totals_and_quantities():
    assert check_order_totals([{"order_id": 1, "total_amount": "-1"}, {"order_id": 2, "total_amount": "0"}]).sample == [1]
    assert check_quantities([{"order_item_id": 5, "quantity": 0}, {"order_item_id": 6, "quantity": 2}]).sample == [5]


def test_transitions():
    r = check_transitions([(1, "CREATED", "PAID"), (2, "COMPLETED", "PAID"), (3, "PAID", "PAID"),
                           (4, "CANCELLED", "SHIPPED"), (5, None, "CREATED")])
    assert r.violations == 2 and {x[0] for x in r.sample} == {2, 4}


def test_lifecycle_rules():
    assert set(ALLOWED_TRANSITIONS) == set(ORDER_STATUSES)
    assert is_valid_transition(None, "CREATED") and not is_valid_transition(None, "PAID")
    assert ("SHIPPED", "COMPLETED") in allowed_transition_pairs()
    assert ("COMPLETED", "PAID") not in allowed_transition_pairs()


def test_fk_and_items_sum():
    assert check_fk("fk_orders_customer", [{"customer_id": 9}], "customer_id", {1, 2}).violations == 1
    orders = [{"order_id": 1, "total_amount": "30.00"}, {"order_id": 2, "total_amount": "10.00"}]
    items = [{"order_id": 1, "quantity": 3, "unit_price": "10.00"}, {"order_id": 2, "quantity": 1, "unit_price": "9.00"}]
    assert check_items_sum(orders, items).sample == [2]


def test_only_critical_failures_fail_the_run():
    assert not should_fail([RuleResult("fk_orders_customer", 3)])
    assert should_fail([RuleResult("valid_status_transition", 1)])


def test_spark_runner_has_sql_for_every_rule():
    from quality.run_quality import rule_sql

    assert set(rule_sql()) == set(RULES)


def test_oltp_gold_compare():
    d1, d2 = "2024-03-01", "2024-03-02"
    oltp = {d1: (10, Decimal("100.00")), d2: (5, Decimal("50.00"))}
    assert compare(oltp, dict(oltp)) == []
    diff = compare(oltp, {d1: (10, Decimal("100.00"))})
    assert len(diff) == 1 and diff[0]["date"] == d2 and diff[0]["gold_orders"] == 0
