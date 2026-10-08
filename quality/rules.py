"""Data-quality rules (pure reference implementations + metadata used by the Spark runner)."""
from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from decimal import Decimal

from domain.lifecycle import is_valid_transition

CRITICAL, WARNING = "critical", "warning"

# name -> (severity, description). Items-sum and FK checks are WARNING: order_items and orders
# come from different topics, so a short-lived mismatch is expected (eventual consistency).
RULES: dict[str, tuple[str, str]] = {
    "order_total_non_negative": (CRITICAL, "orders.total_amount >= 0"),
    "quantity_positive": (CRITICAL, "order_items.quantity > 0"),
    "valid_status_transition": (CRITICAL, "CDC before.status -> after.status follows the state machine"),
    "payment_consistency": (CRITICAL, "no VIOLATION in orders<->payments reconciliation"),
    "order_total_matches_items": (WARNING, "orders.total_amount == sum(quantity*unit_price)"),
    "fk_order_items_order": (WARNING, "order_items.order_id exists in orders"),
    "fk_order_items_product": (WARNING, "order_items.product_id exists in products"),
    "fk_orders_customer": (WARNING, "orders.customer_id exists in customers"),
}


@dataclass
class RuleResult:
    name: str
    violations: int
    sample: list = field(default_factory=list)

    @property
    def severity(self) -> str:
        return RULES[self.name][0]

    @property
    def passed(self) -> bool:
        return self.violations == 0


def _result(name: str, bad: list) -> RuleResult:
    return RuleResult(name, len(bad), bad[:10])


def check_order_totals(orders: Iterable[Mapping]) -> RuleResult:
    return _result("order_total_non_negative", [o["order_id"] for o in orders if Decimal(o["total_amount"]) < 0])


def check_quantities(items: Iterable[Mapping]) -> RuleResult:
    return _result("quantity_positive", [i["order_item_id"] for i in items if int(i["quantity"]) <= 0])


def check_transitions(changes: Iterable[tuple[int, str | None, str]]) -> RuleResult:
    """changes: (order_id, before_status, after_status) from CDC update events."""
    return _result("valid_status_transition",
                   [(oid, a, b) for oid, a, b in changes if a is not None and not is_valid_transition(a, b)])


def check_fk(name: str, children: Iterable[Mapping], fk: str, parent_ids: set) -> RuleResult:
    return _result(name, [c[fk] for c in children if c[fk] not in parent_ids])


def check_items_sum(orders: Iterable[Mapping], items: Iterable[Mapping], tolerance: Decimal = Decimal("0.01")) -> RuleResult:
    sums: dict = {}
    for i in items:
        sums[i["order_id"]] = sums.get(i["order_id"], Decimal("0")) + int(i["quantity"]) * Decimal(i["unit_price"])
    bad = [o["order_id"] for o in orders
           if abs(Decimal(o["total_amount"]) - sums.get(o["order_id"], Decimal("0"))) > tolerance]
    return _result("order_total_matches_items", bad)


def should_fail(results: Iterable[RuleResult]) -> bool:
    return any(r.severity == CRITICAL and not r.passed for r in results)
