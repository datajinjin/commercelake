# Architecture

```
 ┌───────────────┐  WAL (pgoutput)  ┌──────────────┐   JSON, key = PK   ┌─────────────────────────┐
 │ generator     │─▶ PostgreSQL 16 ─▶│ Debezium     │──────────────────▶│ Kafka (KRaft, 6 part.)  │
 │ (INSERT/UPDATE│   5 OLTP tables   │ Kafka Connect│  commerce.public.* │ per-key ordering only   │
 │  /DELETE)     │                   └──────────────┘                    └───────────┬─────────────┘
 └───────────────┘                                                                   │ subscribePattern
                                                                                     ▼
                                          ┌──────────────────────────────────────────────────────┐
                                          │ spark-streaming (Structured Streaming, long-running) │
                                          │  Kafka → Iceberg bronze.cdc_events (append-only)     │
                                          └──────────────────────────┬───────────────────────────┘
      Airflow (batch only)                                           ▼
   ┌─────────────────────┐   docker exec    ┌──────────────────────────────────────────────────┐
   │ silver_apply */10   │ ───────────────▶ │ spark (batch)                                    │
   │ daily_gold_build    │                  │  Silver: LSN-guarded MERGE, PII policy           │
   │ data_quality        │                  │  Gold:   star schema + marts                     │
   │ iceberg_maintenance │                  │  Quality: consistency, DQ rules                  │
   │ backfill (manual)   │                  │  Maintenance: compaction / expire snapshots      │
   │ benchmarks (manual) │                  └──────────────────────────┬───────────────────────┘
   └─────────────────────┘                                             ▼
                                   Iceberg tables (JDBC catalog in catalog-db) on MinIO s3://lakehouse
                                                                       ▲
                                                                 Trino (SQL, :8080)
```

## Components and their role in the data flow

| Component | Role | Where |
|---|---|---|
| PostgreSQL 16 | OLTP source, `wal_level=logical`, publication `commercelake_pub`, `REPLICA IDENTITY FULL` | `postgres/init/` |
| generator | continuous INSERT/UPDATE/DELETE workload, fault injection | `generator/` |
| Debezium 2.7 | WAL → Kafka, key = primary key, decimal as string | `debezium/` |
| Kafka 3.7 (KRaft) | durable per-key ordered log, 6 partitions per topic | `docker-compose.yml`, `kafka/` |
| Spark Structured Streaming | Kafka → Bronze (exactly-once via checkpoint + Iceberg commit) | `spark/bronze/` |
| Spark batch | Silver apply, Gold, quality, maintenance, benchmarks | `spark/`, `quality/`, `benchmarks/` |
| Iceberg 1.5 | table format: ACID MERGE, snapshots/time travel, hidden partitioning, compaction | all layers |
| JDBC catalog (PostgreSQL) | shared Iceberg catalog for Spark **and** Trino | `catalog-db` service |
| MinIO | S3-compatible object storage for data + metadata files | `minio` service |
| Trino 451 | interactive SQL on Iceberg; benchmark query engine | `infra/trino/` |
| Airflow 2.9 | batch/ops orchestration only | `airflow/dags/` |
| Terraform | production reference (never applied) | `infra/terraform/production-reference/` |

## Streaming vs batch boundary

* **Streaming**: only Kafka → Bronze. It must never stop, so it is a Compose service with a
  checkpoint volume, not an Airflow task.
* **Batch (micro-batch every 10 min)**: Bronze → Silver. A MERGE per table is cheap to retry,
  easy to replay and pin to a Bronze snapshot. Silver freshness is therefore minutes, not
  seconds — acceptable for analytics and it keeps the correctness logic in one place.
  Moving Silver to `foreachBatch` streaming is listed as a future improvement.

## Tables

| Namespace | Table | Notes |
|---|---|---|
| bronze | cdc_events | partitioned by `source_table, days(ingested_at)`; raw before/after JSON; **restricted** |
| silver | customers, products, orders, order_items, payments | current state + `_lsn,_source_ts_ms,_op,_is_deleted,_event_id,_applied_at`; merge-on-read |
| silver | _apply_state | incremental watermark per source table |
| gold | dim_customer, dim_product, dim_date, fact_orders, fact_order_items | star schema |
| gold | daily_sales, product_performance, customer_order_metrics, payment_metrics | marts |
| quality | order_payment_consistency, consistency_runs, dq_results | reconciliation + DQ output |
| bench | small_files, part_* | benchmark scratch tables |
