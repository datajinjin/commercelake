# Failure scenarios

| # | Scenario | Automated test (CI) | Live reproduction (local stack) |
|---|----------|---------------------|---------------------------------|
| 1 | Duplicate CDC event | `tests/failure/test_duplicates.py` | `inject_duplicates.py` → Silver → `replay_idempotency.py` |
| 2 | Out-of-order / stale LSN | `tests/failure/test_out_of_order.py` | `inject_stale_event.py` → Silver → query printed by script |
| 3 | DELETE (incl. stale event after delete) | `tests/failure/test_deletes.py` | generator deletes cancelled orders / inactive customers |
| 4 | Schema evolution | `tests/unit/test_schema_evolution.py` | `schema_evolution.py` → Silver log |
| 5 | Backfill / replay | `tests/failure/test_replay.py` | `apply_cdc.py --rebuild` or `replay_idempotency.py` |
| 6 | Replay idempotency | `tests/failure/test_replay.py` | `replay_idempotency.py` |
| 7 | orders/payments late arrival | `tests/failure/test_late_arrival.py` | `GENERATOR_PAYMENT_DELAY_PROB` → consistency job (PENDING) |
| 8 | Payment permanently missing | `tests/failure/test_late_arrival.py` | `FAULT_MISSING_PAYMENT_PROB` → consistency job (VIOLATION) |
| 9 | Spark restart / checkpoint | – (needs Kafka + Spark) | `checkpoint_restart.sh` |
| 10 | Small-file accumulation | – (needs Spark + Trino) | `BRONZE_TRIGGER_SECONDS=2` and `benchmarks/compaction/run.py` |
