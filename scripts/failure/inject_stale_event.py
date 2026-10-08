"""Failure scenario 2: out-of-order / stale event.

Picks an order with >= 3 CDC events and re-publishes its OLDEST update AFTER the newer ones.
Expected: after Silver runs, silver.orders still has the latest status (LSN guard).
Prints the Trino query to check."""
from __future__ import annotations

import json

from scripts.kafka_io import producer, read_topic, value_fields


def main() -> None:
    topic = "commerce.public.orders"
    by_key: dict[str, list[dict]] = {}
    for m in read_topic(topic):
        if m["value"] is not None:
            by_key.setdefault(m["key"], []).append(m)
    candidates = [v for v in by_key.values() if len(v) >= 3]
    if not candidates:
        raise SystemExit("no order with >= 3 events yet; let the generator run longer")
    events = sorted(candidates[-1], key=lambda m: m["offset"])
    stale, latest = events[1], events[-1]  # events[0] is usually the insert
    prod = producer()
    prod.produce(topic, key=stale["key"], value=stale["value"])
    prod.flush()
    order_id = json.loads(stale["key"])["order_id"]
    print(f"re-published stale event for order_id={order_id}: {value_fields(stale['value'])}")
    print(f"latest event: {value_fields(latest['value'])}")
    print("after the next Silver run, check:")
    print(f"  SELECT order_id, status, _lsn FROM lakehouse.silver.orders WHERE order_id = {order_id};")
    print(f"  expected status={value_fields(latest['value'])['after_status']} "
          f"_lsn={value_fields(latest['value'])['lsn']}")


if __name__ == "__main__":
    main()
