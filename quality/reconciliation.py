"""Cross-table (orders <-> payments) eventual-consistency classification (pure).

orders and payments arrive on different Kafka topics, so there is no global order between
them. A PAID order without its payment is not automatically an error: it may just be a
late-arriving dependency. Each order is classified as

  CONSISTENT  – dependency satisfied
  PENDING     – dependency missing/contradicting but still inside the grace window
  VIOLATION   – still missing/contradicting after the grace window, or an unrecoverable
                contradiction (duplicate charge, amount mismatch)

Time basis (important):
  * anchors use SOURCE event time (Debezium source.ts_ms), not ingestion time;
  * "now" is the reference time = min(high-watermark of orders stream, of payments stream).
    If the pipeline stalls, the reference time stalls too, so an outage does not turn every
    in-flight order into a false VIOLATION.

quality/consistency_job.py implements the same decision table in Spark SQL.
"""
from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal
from enum import Enum

from domain.lifecycle import PAID_FAMILY


class ConsistencyState(str, Enum):
    PENDING = "PENDING"
    CONSISTENT = "CONSISTENT"
    VIOLATION = "VIOLATION"


@dataclass(frozen=True)
class OrderSnapshot:
    order_id: int
    status: str
    total_amount: Decimal
    event_ts_ms: int  # source ts of the latest applied order event


@dataclass(frozen=True)
class PaymentRecord:
    payment_id: int
    order_id: int
    status: str
    amount: Decimal
    event_ts_ms: int


@dataclass(frozen=True)
class PaymentSummary:
    total_count: int = 0
    succeeded_count: int = 0
    succeeded_amount: Decimal | None = None
    first_payment_ts_ms: int | None = None
    first_succeeded_ts_ms: int | None = None


@dataclass(frozen=True)
class Verdict:
    state: ConsistencyState
    reason: str


def summarize_payments(payments: Iterable[PaymentRecord]) -> PaymentSummary:
    ps = list(payments)
    succ = [p for p in ps if p.status == "SUCCEEDED"]
    return PaymentSummary(
        total_count=len(ps),
        succeeded_count=len(succ),
        succeeded_amount=sum((p.amount for p in succ), Decimal("0")) if succ else None,
        first_payment_ts_ms=min((p.event_ts_ms for p in ps), default=None),
        first_succeeded_ts_ms=min((p.event_ts_ms for p in succ), default=None),
    )


def reference_time_ms(*stream_watermarks_ms: int | None) -> int | None:
    present = [w for w in stream_watermarks_ms if w is not None]
    return min(present) if present else None


def _within(reference_ms: int, anchor_ms: int | None, grace_ms: int) -> bool:
    return anchor_ms is None or reference_ms - anchor_ms <= grace_ms


def classify(order: OrderSnapshot | None, summary: PaymentSummary, reference_ms: int, grace_ms: int) -> Verdict:
    P, C, V = ConsistencyState.PENDING, ConsistencyState.CONSISTENT, ConsistencyState.VIOLATION
    if order is None:
        if summary.total_count == 0:
            return Verdict(C, "no_data")
        # payment arrived first (or order was deleted/never captured)
        if _within(reference_ms, summary.first_payment_ts_ms, grace_ms):
            return Verdict(P, "order_not_arrived")
        return Verdict(V, "orphan_payment")

    if order.status in PAID_FAMILY:
        if summary.succeeded_count == 0:
            if _within(reference_ms, order.event_ts_ms, grace_ms):
                return Verdict(P, "payment_not_arrived")
            return Verdict(V, "payment_missing")
        if summary.succeeded_count > 1:
            return Verdict(V, "duplicate_charge")
        if summary.succeeded_amount != order.total_amount:
            return Verdict(V, "amount_mismatch")
        return Verdict(C, "ok")

    if order.status == "CREATED":
        if summary.succeeded_count > 0:
            # payment already captured, order status update not yet arrived
            if _within(reference_ms, summary.first_succeeded_ts_ms, grace_ms):
                return Verdict(P, "order_update_pending")
            return Verdict(V, "charged_but_order_not_paid")
        return Verdict(C, "ok")

    if order.status == "CANCELLED":
        if summary.succeeded_count > 0:
            if _within(reference_ms, order.event_ts_ms, grace_ms):
                return Verdict(P, "refund_pending")
            return Verdict(V, "cancelled_but_charged")
        return Verdict(C, "ok")

    return Verdict(V, f"unknown_status:{order.status}")
