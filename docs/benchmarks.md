# Benchmarks

Numbers below come from one local run (2026-10-08~09) on a Windows laptop, Docker Desktop
limit ~7.7 GiB, Spark `local[*]` (8 CPU), **`BENCH_EVENTS=20000`** — not the default 1M.
Full context, environment and reproduction commands: [evidence.md](evidence.md).
Raw output goes to `benchmarks/results/<name>.json` (git-ignored) and the end of the job log.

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

Result (20,000 rows, 5 Trino runs per side, 0 rewrite failures):

| | data files | total size | Trino median | min~max |
|---|---|---|---|---|
| before compaction | 2,000 | 4,886,770 B | 4,397.3 ms | 3,625.4~5,989.2 ms |
| after compaction | 1 | 320,564 B | 320.7 ms | 298.7~383.5 ms |

~13.7× faster by median, under these conditions: 20,000 rows deliberately split into 2,000 small
files (50 appends × 40 files), single node. This is not a measurement of small files produced by
the streaming ingest. The size drop is mostly per-file Parquet metadata overhead.

## B. Partition strategy — `make bench-partitioning`

Tables: `part_none`, `part_day` (`days(order_created_at)`), `part_day_bucket`
(`days(...)`, `bucket(16, customer_id)`). Queries: one-week revenue (date filter), one customer
for one month (date + key filter), full-scan monthly aggregate.
Hypotheses to test (not assumed): day partitioning helps date filters; bucketing helps point
lookups but multiplies file count, which can hurt full scans at small scale.

Result: **not completed.** The same 20,000 rows were stored as 8 data files (361,023 B) in
`part_none` and 180 files (745,172 B) in `part_day`. The `part_day_bucket` variant opens a
Parquet writer per partition (`FanoutDataWriter`) and ran out of memory: Java heap OOM
(`HeapBytesCompressor`) at 20,000 rows, a silent process exit at 5,000 rows. No query timings
were collected.

## C. Data skew — `make bench-skew`

`BENCH_HOT_RATIO` (default 0.4) of fact rows use `product_id = 1`; a sort-merge join to a
product dimension (broadcast disabled) then aggregates by category. Variants: baseline (AQE off),
AQE skew join, manual salting (`BENCH_SALT_BUCKETS`). Reported: wall time and the worst
max/median task-time ratio per variant from the Spark REST API (the same data as the Spark UI
stage page on :4041). The script asserts all variants return identical results.

Result (20,000 rows, hot ratio 0.4 (observed 0.401), 16 salt buckets, one run per variant):

| variant | wall time | worst stage max/median | notes |
|---|---|---|---|
| baseline | 4,165.6 ms | 4.6× (median 132 ms, max 606 ms, 64 tasks) | reference |
| AQE skew join | 917.1 ms | 1.2× (median 88 ms, max 104 ms, 8 tasks) | ~4.5× faster |
| salting | 2,310.6 ms | 4.1× (median 19 ms, max 78 ms, 64 tasks) | ~1.8× faster |

`results_equal_across_variants: true`. Caveats: single run, small scale. AQE also coalesced
partitions (8 tasks), so its ratio is not directly comparable to baseline; salting's tasks are so
short (median 19 ms) that its ratio is mostly noise.

## D. Cross-topic arrival lag — `make lag`

Measured from Bronze: PAID order update vs its SUCCEEDED payment, as source-time lag and as
ingestion lag. Output includes P50/P95/P99 and `recommended_grace_ms = max(60 s, 2 × P99)`,
which the consistency job picks up automatically (unless `GRACE_WINDOW_MS` is set).

Result (720 PAID↔payment pairs):

| | p50 | p95 | p99 | max |
|---|---|---|---|---|
| source lag | 0 | 10,716 ms | 18,033 ms | 20,164 ms |
| arrival lag | 0 | 0 | 30,005 ms | 30,017 ms |

Recommended grace 60,010 ms; the consistency job used it (`grace_source: measured:arrival_lag.json`).
These values are produced by configuration, not system limits: arrival p99 ≈ `BRONZE_TRIGGER_SECONDS=30`,
source max ≈ generator `PAYMENT_DELAY_MAX_SEC=20`.
