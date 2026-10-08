"""Verify the per-key Kafka ordering invariant on live CDC topics.

  * message key == PostgreSQL primary key (e.g. {"order_id": 42})
  * every key lives in exactly one partition
  * inside that partition, source LSN increases with Kafka offset
Prints one full order lifecycle as evidence. Exit 1 if the partition invariant is broken.
"""
from __future__ import annotations

import argparse
import json
import sys

from scripts.kafka_io import read_topic, value_fields
from tools.partition_invariant import KeyObservation, check_partition_invariant


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--topic", default="commerce.public.orders")
    p.add_argument("--expect-key", default="order_id")
    a = p.parse_args()
    msgs = [m for m in read_topic(a.topic) if m["value"] is not None]
    obs = []
    for m in msgs:
        f = value_fields(m["value"])
        obs.append(KeyObservation(m["key"], m["partition"], m["offset"], f["lsn"],
                                  f"{f['op']} {f['before_status']}->{f['after_status']}"))
    report = check_partition_invariant(obs)
    print(f"topic={a.topic} records={report.records} keys={report.keys} key_fields={sorted(report.key_fields)}")
    print(f"partition invariant: {'OK' if report.partition_invariant_ok else 'BROKEN'} "
          f"(keys in >1 partition: {len(report.multi_partition_keys)})")
    print(f"re-published duplicates (same LSN): {len(report.duplicate_lsn_keys)} keys; "
          f"stale replays (LSN went down): {len(report.lsn_regression_keys)} keys")
    by_key: dict[str, list[KeyObservation]] = {}
    for o in obs:
        by_key.setdefault(o.key, []).append(o)
    sample = max(by_key.values(), key=len, default=[])
    if sample:
        print(f"\nlongest lifecycle, key={sample[0].key}:")
        for o in sorted(sample, key=lambda x: x.offset):
            print(f"  partition={o.partition} offset={o.offset:<8} lsn={o.lsn:<14} {o.label}")
    ok = report.partition_invariant_ok and report.key_fields == {a.expect_key}
    if report.key_fields != {a.expect_key}:
        print(f"UNEXPECTED key fields {sorted(report.key_fields)}; expected ['{a.expect_key}']")
    print(json.dumps({"ok": ok}))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
