"""Benchmark A: small-file accumulation vs compaction.

Writes BENCH_EVENTS rows as BENCH_SMALL_APPENDS appends of BENCH_FILES_PER_APPEND files each
(mimicking a too-short streaming trigger), measures file stats + Trino latency, runs
rewrite_data_files, measures again. Results -> benchmarks/results/compaction.json
"""
from __future__ import annotations

import os

from benchmarks.common import bench_events, file_stats, synthetic_orders, time_trino, write_result
from spark.common.settings import BENCH_NS, CATALOG
from spark.common.spark_session import build_spark

TABLE = f"{BENCH_NS}.small_files"
QUERY = ("SELECT date_trunc('day', order_created_at) AS d, status, count(*), sum(amount) "
         "FROM small_files GROUP BY 1, 2")


def main() -> None:
    n = bench_events(1_000_000)
    appends = int(os.environ.get("BENCH_SMALL_APPENDS", "50"))
    files_per_append = int(os.environ.get("BENCH_FILES_PER_APPEND", "40"))
    spark = build_spark("bench-compaction")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {BENCH_NS}")
    spark.sql(f"DROP TABLE IF EXISTS {TABLE}")
    df = synthetic_orders(spark, n)
    spark.createDataFrame([], df.schema).writeTo(TABLE).using("iceberg").create()
    chunk = max(1, n // appends)
    for i in range(appends):
        df.where(f"order_id >= {i * chunk} AND order_id < {n if i == appends - 1 else (i + 1) * chunk}") \
          .repartition(files_per_append).writeTo(TABLE).append()
    before = {**file_stats(spark, TABLE), "trino": time_trino(QUERY)}
    rewrite = spark.sql(f"""CALL {CATALOG}.system.rewrite_data_files(
        table => 'bench.small_files', options => map('target-file-size-bytes', '134217728'))""").collect()
    after = {**file_stats(spark, TABLE), "trino": time_trino(QUERY)}
    write_result("compaction", {
        "params": {"events": n, "appends": appends, "files_per_append": files_per_append},
        "query": QUERY, "before": before, "after": after,
        "rewrite_result": [r.asDict() for r in rewrite],
    })


if __name__ == "__main__":
    main()
