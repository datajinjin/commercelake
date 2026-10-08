# Benchmarks

**No numbers are recorded in this repository yet.** Every section below says
"Run benchmark to populate this section" until the scripts have been run on a real machine;
results are written to `benchmarks/results/<name>.json` (git-ignored) together with the host
environment. Copy numbers here only from those files.

## Common method

* Data: `benchmarks/common.py::synthetic_orders` generates CDC-shaped order facts directly in
  Spark (`BENCH_EVENTS` = 100000 / 1000000 / 5000000 / 10000000). The OLTP generator is not
  used for scale runs: at a few hundred ops/s it would take hours to produce 10M events.
* Query engine for latency/scan: Trino (`time_trino`): 1 warm-up + 5 runs, median reported, plus
  Trino's `processedBytes` / `processedRows`.
* Caveat: single machine, Spark `local[*]`, MinIO on local disk. Results are **relative**
  comparisons between variants on the same machine, not cluster performance.

## A. Small files / compaction — `make bench-compaction`

Method: write the dataset as `BENCH_SMALL_APPENDS` (50) appends × `BENCH_FILES_PER_APPEND` (40)
files, measure file count / average file size / Trino latency, run `rewrite_data_files`
(target 128 MB), measure again.

Run benchmark to populate this section

| | data files | avg file size | Trino median | processed bytes |
|---|---|---|---|---|
| before compaction | – | – | – | – |
| after compaction | – | – | – | – |

## B. Partition strategy — `make bench-partitioning`

Tables: `part_none`, `part_day` (`days(order_created_at)`), `part_day_bucket`
(`days(...)`, `bucket(16, customer_id)`). Queries: one-week revenue (date filter), one customer
for one month (date + key filter), full-scan monthly aggregate.
Hypotheses to test (not assumed): day partitioning helps date filters; bucketing helps point
lookups but multiplies file count, which can hurt full scans at small scale.

Run benchmark to populate this section

## C. Data skew — `make bench-skew`

`BENCH_HOT_RATIO` (default 0.4) of fact rows use `product_id = 1`; a sort-merge join to a
product dimension (broadcast disabled) then aggregates by category. Variants: baseline (AQE off),
AQE skew join, manual salting (`BENCH_SALT_BUCKETS`). Reported: wall time and the worst
max/median task-time ratio per variant from the Spark REST API (the same data as the Spark UI
stage page on :4041). The script asserts all variants return identical results.

Run benchmark to populate this section

## D. Cross-topic arrival lag — `make lag`

Measured from Bronze: PAID order update vs its SUCCEEDED payment, as source-time lag and as
ingestion lag. Output includes P50/P95/P99 and `recommended_grace_ms = max(60 s, 2 × P99)`,
which the consistency job picks up automatically (unless `GRACE_WINDOW_MS` is set).

Run benchmark to populate this section
