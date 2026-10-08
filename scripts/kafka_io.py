"""Small confluent-kafka helpers shared by verification / fault-injection scripts."""
from __future__ import annotations

import json
import os


def bootstrap() -> str:
    return os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")


def read_topic(topic: str, max_messages: int | None = None) -> list[dict]:
    """Read a topic from the beginning up to the current high watermarks (all partitions)."""
    from confluent_kafka import Consumer, TopicPartition

    c = Consumer({"bootstrap.servers": bootstrap(), "group.id": "commercelake-verifier",
                  "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    meta = c.list_topics(topic, timeout=10)
    if topic not in meta.topics or meta.topics[topic].error:
        raise SystemExit(f"topic {topic} not found - is the connector running?")
    parts = list(meta.topics[topic].partitions)
    ends = {}
    assign = []
    for p in parts:
        low, high = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
        if high > low:
            ends[p] = high
            assign.append(TopicPartition(topic, p, low))
    c.assign(assign)
    out: list[dict] = []
    done: set[int] = set()
    while len(done) < len(ends):
        msg = c.poll(5.0)
        if msg is None:
            break
        if msg.error():
            raise SystemExit(str(msg.error()))
        out.append({"key": msg.key().decode() if msg.key() else None,
                    "value": msg.value().decode() if msg.value() else None,
                    "partition": msg.partition(), "offset": msg.offset()})
        if msg.offset() >= ends[msg.partition()] - 1:
            done.add(msg.partition())
        if max_messages and len(out) >= max_messages:
            break
    c.close()
    return out


def producer():
    from confluent_kafka import Producer

    # murmur2_random == Java default partitioner used by Kafka Connect. librdkafka's default
    # (consistent_random/CRC32) would route the same key to a different partition.
    return Producer({"bootstrap.servers": bootstrap(), "partitioner": "murmur2_random"})


def value_fields(value: str | None) -> dict:
    if value is None:
        return {}
    v = json.loads(value)
    v = v.get("payload", v) if "schema" in v else v
    return {"op": v.get("op"), "lsn": int(v["source"]["lsn"]),
            "before_status": (v.get("before") or {}).get("status"),
            "after_status": (v.get("after") or {}).get("status")}
