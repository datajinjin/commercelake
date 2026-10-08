"""Failure scenario 1: re-publish the last N CDC records of a topic unchanged (at-least-once
redelivery). Expected: Bronze stores them (append-only, same event_id), Silver is unchanged.
Verify with scripts/failure/replay_idempotency.py or by re-running Silver and comparing."""
from __future__ import annotations

import argparse

from scripts.kafka_io import producer, read_topic


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--topic", default="commerce.public.orders")
    p.add_argument("--count", type=int, default=100)
    a = p.parse_args()
    msgs = [m for m in read_topic(a.topic) if m["value"] is not None][-a.count:]
    prod = producer()
    moved = 0
    for m in msgs:
        def cb(err, rec, orig=m):
            nonlocal moved
            if err is None and rec.partition() != orig["partition"]:
                moved += 1
        prod.produce(a.topic, key=m["key"], value=m["value"], on_delivery=cb)
    prod.flush()
    print(f"re-published {len(msgs)} records to {a.topic}; landed in a different partition: {moved}")


if __name__ == "__main__":
    main()
