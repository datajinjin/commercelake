"""Shared helpers for benchmarks: data generation, Trino timing, Iceberg file stats, results."""
from __future__ import annotations

import json
import os
import platform
import statistics
import time
from pathlib import Path

RESULTS_DIR = Path(__file__).resolve().parent / "results"


def bench_events(default: int = 1_000_000) -> int:
    return int(os.environ.get("BENCH_EVENTS", default))


def synthetic_orders(spark, n: int, num_customers: int | None = None, num_products: int = 5000,
                     hot_ratio: float = 0.0, days: int = 180, seed: int = 42):
    """CDC-shaped order facts generated directly in Spark (reaches 10M rows without waiting
    for the OLTP generator). hot_ratio of rows go to product_id=1 (skew)."""
    from pyspark.sql import functions as F

    num_customers = num_customers or max(1000, n // 20)
    r = F.rand(seed)
    return (
        spark.range(n).withColumnRenamed("id", "order_id")
        .withColumn("customer_id", (F.rand(seed + 1) * num_customers).cast("bigint") + 1)
        .withColumn("product_id", F.when(r < hot_ratio, F.lit(1))
                    .otherwise((F.rand(seed + 2) * (num_products - 1)).cast("bigint") + 2))
        .withColumn("quantity", (F.rand(seed + 3) * 3).cast("int") + 1)
        .withColumn("amount", (F.rand(seed + 4) * 300000 + 1000).cast("decimal(12,2)"))
        .withColumn("status", F.element_at(F.array(*[F.lit(s) for s in
                    ["CREATED", "PAID", "SHIPPED", "COMPLETED", "CANCELLED"]]),
                    (F.rand(seed + 5) * 5).cast("int") + 1))
        .withColumn("order_created_at", F.timestamp_seconds(
            F.lit(1_704_067_200) + (F.rand(seed + 6) * days * 86400).cast("bigint")))  # from 2024-01-01 UTC
    )


def trino_cursor():
    import trino

    conn = trino.dbapi.connect(host=os.environ.get("TRINO_HOST", "trino"),
                               port=int(os.environ.get("TRINO_PORT", "8080")),
                               user="commercelake-bench", catalog="lakehouse", schema="bench")
    return conn.cursor()


def time_trino(sql: str, runs: int = 5, warmup: int = 1) -> dict:
    """Median wall time over `runs` (after warmup) + Trino-reported processed bytes/rows."""
    cur = trino_cursor()
    for _ in range(warmup):
        cur.execute(sql)
        cur.fetchall()
    times, stats = [], {}
    for _ in range(runs):
        t0 = time.perf_counter()
        cur.execute(sql)
        cur.fetchall()
        times.append((time.perf_counter() - t0) * 1000)
        stats = dict(cur.stats or {})
    return {"median_ms": round(statistics.median(times), 1), "min_ms": round(min(times), 1),
            "max_ms": round(max(times), 1), "runs": runs,
            "processed_bytes": stats.get("processedBytes"), "processed_rows": stats.get("processedRows")}


def file_stats(spark, table: str) -> dict:
    row = spark.sql(f"SELECT COUNT(*) AS files, COALESCE(SUM(file_size_in_bytes), 0) AS bytes, "
                    f"COALESCE(AVG(file_size_in_bytes), 0) AS avg_bytes FROM {table}.files").collect()[0]
    return {"data_files": row["files"], "total_bytes": row["bytes"], "avg_file_kb": round(row["avg_bytes"] / 1024, 1)}


def environment() -> dict:
    return {"platform": platform.platform(), "cpu_count": os.cpu_count(),
            "spark_driver_memory": os.environ.get("SPARK_DRIVER_MEMORY"),
            "note": "single-node Docker Compose, Spark local[*], MinIO on local disk; relative comparison only"}


def write_result(name: str, payload: dict) -> Path:
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    payload = {"benchmark": name, "recorded_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
               "environment": environment(), **payload}
    path = RESULTS_DIR / f"{name}.json"
    path.write_text(json.dumps(payload, indent=2, default=str))
    print(json.dumps(payload, indent=2, default=str))
    return path
