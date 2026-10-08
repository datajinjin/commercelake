# Debezium connector

`connectors/commerce-postgres.json` is a template; `${VAR}` placeholders are filled from the
environment by `tools/register_connector.py` (run by the `debezium-register` compose service),
so no credentials live in the repository.

Key design points (verified by `scripts/verify_partitioning.py`, not assumed):

* **Message key** – no `message.key.columns` override is configured, so Debezium derives the
  Kafka record key from the table primary key, e.g. `{"order_id": 1042}`.
  With the JSON converter and `schemas.enable=false` the key is that plain JSON object.
* **Partitioning** – Kafka Connect's producer uses the Java default partitioner
  (murmur2 over the serialized key), so every change of one row lands in one partition.
* `REPLICA IDENTITY FULL` on all tables → UPDATE/DELETE events carry a full `before` image.
* `decimal.handling.mode=string` → NUMERIC money values arrive as exact strings, not floats.
* `tombstones.on.delete=true` → a DELETE produces a delete event (`op=d`) followed by a
  null-value tombstone. Bronze stores the delete event and drops the tombstone
  (tombstones only exist for log compaction).
