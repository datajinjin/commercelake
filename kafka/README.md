# Kafka

Single-broker KRaft cluster (`apache/kafka` image, no ZooKeeper) defined in `docker-compose.yml`.

* Automatic topic creation on the broker is **disabled**. CDC topics
  (`commerce.public.<table>`) are created by the Debezium connector through
  `topic.creation.default.*`, so the partition count is explicit
  (`KAFKA_TOPIC_PARTITIONS`, default 6).
* Kafka guarantees ordering **per partition only**. The invariant we rely on:

  > All CDC events for the same aggregate key must be routed to the same Kafka partition so
  > per-key ordering is preserved.

* There is **no global ordering across topics**: an `orders` change and the related `payments`
  change can be consumed in either order. That is handled downstream by the cross-table
  reconciliation (PENDING / CONSISTENT / VIOLATION), not by Kafka.
* Producers that re-publish events (the failure-injection scripts) must use a
  murmur2-compatible partitioner. librdkafka's default (`consistent_random`, CRC32) would
  send the same key to a *different* partition than the Java producer used by Kafka Connect
  and silently break the invariant. The scripts set `partitioner=murmur2_random`.
