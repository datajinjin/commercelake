"""Canonical commerce domain rules shared by the generator, Silver/Gold jobs and data quality.

Keeping these in one module means the generator, the quality checks and the Gold revenue
definition cannot silently drift apart.
"""
from __future__ import annotations

ORDER_STATUSES = ("CREATED", "PAID", "SHIPPED", "COMPLETED", "CANCELLED")

# Valid order state machine. Anything else observed in CDC (before.status -> after.status)
# is a data-quality violation.
ALLOWED_TRANSITIONS: dict[str, frozenset[str]] = {
    "CREATED": frozenset({"PAID", "CANCELLED"}),
    "PAID": frozenset({"SHIPPED", "CANCELLED"}),
    "SHIPPED": frozenset({"COMPLETED"}),
    "COMPLETED": frozenset(),
    "CANCELLED": frozenset(),
}

# Orders in these states must be backed by exactly one SUCCEEDED payment.
PAID_FAMILY = frozenset({"PAID", "SHIPPED", "COMPLETED"})

# Revenue recognition used by Gold AND by the OLTP-vs-Gold reconciliation.
REVENUE_STATUSES = PAID_FAMILY

PAYMENT_STATUSES = ("SUCCEEDED", "FAILED", "REFUNDED")


def is_valid_transition(prev: str | None, new: str) -> bool:
    """True if prev -> new is allowed. A None prev means a fresh insert (must be CREATED)."""
    if prev is None:
        return new == "CREATED"
    if prev == new:
        return True
    return new in ALLOWED_TRANSITIONS.get(prev, frozenset())


def allowed_transition_pairs() -> list[tuple[str, str]]:
    return sorted((a, b) for a, targets in ALLOWED_TRANSITIONS.items() for b in targets)
