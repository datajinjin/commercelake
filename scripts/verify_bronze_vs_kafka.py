"""After a crash/restart of the streaming job: check Bronze has no duplicate Kafka records and
report how far it lags behind the topics (run inside the spark container).

  duplicates  = rows sharing (kafka_topic, kafka_partition, kafka_offset)  -> must be 0
  lag         = high watermark - 1 - max ingested offset per partition
"""
from __future__ import annotations

import sys

from spark.common.settings import BRONZE_TABLE, kafka_bootstrap
from spark.common.spark_session import build_spark


def main() -> int:
    from confluent_kafka import Consumer, TopicPartition

    spark = build_spark("verify-bronze-vs-kafka")
    dups = spark.sql(f"""SELECT COUNT(*) FROM (SELECT kafka_topic, kafka_partition, kafka_offset
                         FROM {BRONZE_TABLE} GROUP BY 1, 2, 3 HAVING COUNT(*) > 1)""").collect()[0][0]
    maxes = {(r[0], r[1]): r[2] for r in spark.sql(
        f"SELECT kafka_topic, kafka_partition, MAX(kafka_offset) FROM {BRONZE_TABLE} GROUP BY 1, 2").collect()}
    c = Consumer({"bootstrap.servers": kafka_bootstrap(), "group.id": "commercelake-bronze-verify"})
    total_lag = 0
    for topic in sorted({t for t, _ in maxes}):
        for p in c.list_topics(topic, timeout=10).topics[topic].partitions:
            _, high = c.get_watermark_offsets(TopicPartition(topic, p), timeout=10)
            lag = max(0, high - 1 - maxes.get((topic, p), -1))
            total_lag += lag
            print(f"{topic}[{p}] high={high} bronze_max={maxes.get((topic, p))} lag={lag}")
    c.close()
    print(f"duplicate kafka records in bronze: {dups}")
    print(f"total lag (offsets, includes trailing tombstones): {total_lag}")
    return 0 if dups == 0 else 1


if __name__ == "__main__":
    sys.exit(main())
