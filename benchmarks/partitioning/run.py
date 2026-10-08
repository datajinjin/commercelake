"""Benchmark B: partition strategy (none vs day vs day+bucket(16, customer_id)).

Same data in three tables; three representative queries timed through Trino, with Trino's
processed bytes as the scan metric. No strategy is assumed to win.
Results -> benchmarks/results/partitioning.json
"""
from __future__ import annotations

from benchmarks.common import bench_events, file_stats, synthetic_orders, time_trino, write_result
from spark.common.settings import BENCH_NS
from spark.common.spark_session import build_spark

STRATEGIES = {
    "part_none": "",
    "part_day": "PARTITIONED BY (days(order_created_at))",
    "part_day_bucket": "PARTITIONED BY (days(order_created_at), bucket(16, customer_id))",
}
QUERIES = {
    "one_week_revenue": ("SELECT status, sum(amount) FROM {t} WHERE order_created_at >= TIMESTAMP '2024-03-01 00:00:00 UTC' "
                         "AND order_created_at < TIMESTAMP '2024-03-08 00:00:00 UTC' GROUP BY status"),
    "one_customer_one_month": ("SELECT count(*), sum(amount) FROM {t} WHERE customer_id = 4242 "
                               "AND order_created_at >= TIMESTAMP '2024-03-01 00:00:00 UTC' "
                               "AND order_created_at < TIMESTAMP '2024-04-01 00:00:00 UTC'"),
    "full_scan_aggregate": "SELECT date_trunc('month', order_created_at), count(*), sum(amount) FROM {t} GROUP BY 1",
}


def main() -> None:
    n = bench_events(1_000_000)
    spark = build_spark("bench-partitioning")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {BENCH_NS}")
    src = synthetic_orders(spark, n).cache()
    src.createOrReplaceTempView("bench_src")
    results = {}
    for name, spec in STRATEGIES.items():
        spark.sql(f"DROP TABLE IF EXISTS {BENCH_NS}.{name}")
        spark.sql(f"CREATE TABLE {BENCH_NS}.{name} USING iceberg {spec} AS SELECT * FROM bench_src")
        results[name] = {"files": file_stats(spark, f"{BENCH_NS}.{name}"),
                         "queries": {q: time_trino(sql.format(t=name)) for q, sql in QUERIES.items()}}
    write_result("partitioning", {"params": {"events": n}, "strategies": STRATEGIES, "queries": QUERIES,
                                  "results": results})


if __name__ == "__main__":
    main()
