# Failure model

What can go wrong between the OLTP commit and a Gold row, how the design handles it, and
the evidence (test in CI or script against the live stack). Scripts: `scripts/failure/`.

| # | Failure | Handling | Evidence |
|---|---|---|---|
| 1 | Duplicate delivery (Connect restart, producer retry, re-publish) | `event_id = sha256(table|lsn|op|key)`; Silver dedupes by id and the MERGE guard `s._lsn > t._lsn` ignores equal LSNs | `tests/failure/test_duplicates.py`; `inject_duplicates.py` |
| 2 | Out-of-order / stale event | only a strictly higher LSN can update a row; Bronze stores everything, Silver keeps max-LSN version | `tests/failure/test_out_of_order.py` (all permutations); `inject_stale_event.py` |
| 3 | DELETE | soft-delete tombstone keeps its LSN → stale event cannot resurrect; PII-restricted tombstones keep only the PK | `tests/failure/test_deletes.py` |
| 4 | Schema evolution | Bronze stores raw JSON (no break). Silver adds new columns as STRING; on PII tables they are quarantined | `tests/unit/test_schema_evolution.py`; `schema_evolution.py` |
| 5 | Backfill / replay | `apply_cdc.py --full` / `--rebuild` (drop Silver, rebuild from Bronze) | `tests/failure/test_replay.py`; `backfill` DAG |
| 6 | Replay idempotency | max-LSN semantics are commutative + idempotent; checked on the live stack with a pinned Bronze snapshot | `tests/failure/test_replay.py`; `replay_idempotency.py` |
| 7 | orders/payments late arrival | PENDING within grace window, anchored on source time, reference = min stream watermark | `tests/failure/test_late_arrival.py` |
| 8 | Payment permanently missing | VIOLATION after grace; DQ task fails | `tests/failure/test_late_arrival.py`; `FAULT_MISSING_PAYMENT_PROB` |
| 9 | Spark streaming crash | checkpoint (Kafka offsets) + Iceberg commit per batch id; restart resumes | `checkpoint_restart.sh` + `verify_bronze_vs_kafka.py` (local only) |
| 10 | Small-file accumulation | short triggers + MOR MERGE create many files; `iceberg_maintenance` compacts | `benchmarks/compaction/run.py` (local only) |

## Assumptions and known gaps

* **Kafka retention**: if Bronze is down longer than topic retention (7 days), `failOnDataLoss=true`
  stops the stream instead of silently skipping. Recovery = Debezium re-snapshot (`snapshot.mode`), not
  automated here.
* **Replication slot growth**: if Debezium stops, PostgreSQL retains WAL for the slot. Monitoring
  `pg_replication_slots` lag is a production requirement (not implemented).
* **Incremental Silver overlap**: Silver re-reads the last 15 min of `ingested_at` to cover late
  micro-batch commits; a commit delayed longer than that would need `--full`. Idempotency makes the
  overlap safe.
* **Consistency anchor** uses the latest order event time, so a later status change (e.g. SHIPPED)
  restarts the grace clock for a still-missing payment. Anchoring on the PAID transition time from
  Bronze is a future improvement.
* **Primary-key updates** are not supported (Debezium emits delete + create with different keys;
  the generator never updates keys).
