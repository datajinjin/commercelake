"""Benchmark C: data skew in a shuffle join (BENCH_HOT_RATIO of rows on product_id=1).

Variants (same query, same data, broadcast disabled so a sort-merge join is forced):
  baseline  – AQE off
  aqe       – AQE on with skew-join splitting
  salting   – AQE off, manual salting of the hot key
For each variant: wall time and, from the Spark REST API, the worst max/median task-time ratio
across the variant's stages (the skew signature visible in the Spark UI).
Results are asserted equal across variants. -> benchmarks/results/skew.json
"""
from __future__ import annotations

import json
import os
import time
import urllib.request

from pyspark.sql import functions as F

from benchmarks.common import bench_events, synthetic_orders, write_result
from spark.common.spark_session import build_spark

SALT = int(os.environ.get("BENCH_SALT_BUCKETS", "16"))


def _get(url: str):
    with urllib.request.urlopen(url, timeout=10) as r:
        return json.loads(r.read())


def stage_skew(spark, since_stage: int) -> dict:
    base = spark.sparkContext.uiWebUrl
    app = spark.sparkContext.applicationId
    stages = [s for s in _get(f"{base}/api/v1/applications/{app}/stages?status=complete") if s["stageId"] > since_stage]
    worst = {"ratio": 0.0}
    for s in stages:
        summ = _get(f"{base}/api/v1/applications/{app}/stages/{s['stageId']}/{s['attemptId']}/taskSummary"
                    f"?quantiles=0.5,1.0")
        med, mx = summ["executorRunTime"]
        if s["numCompleteTasks"] > 1 and med > 0 and mx / med > worst["ratio"]:
            worst = {"ratio": round(mx / med, 1), "stage_id": s["stageId"], "tasks": s["numCompleteTasks"],
                     "median_task_ms": med, "max_task_ms": mx}
    return worst


def last_stage_id(spark) -> int:
    base, app = spark.sparkContext.uiWebUrl, spark.sparkContext.applicationId
    ids = [s["stageId"] for s in _get(f"{base}/api/v1/applications/{app}/stages")]
    return max(ids) if ids else -1


def run_variant(spark, name, facts, dims, aqe: bool, salted: bool) -> dict:
    spark.conf.set("spark.sql.adaptive.enabled", str(aqe).lower())
    spark.conf.set("spark.sql.adaptive.skewJoin.enabled", str(aqe).lower())
    since = last_stage_id(spark)
    t0 = time.perf_counter()
    if salted:
        f = facts.withColumn("salt", F.when(F.col("product_id") == 1, (F.rand(7) * SALT).cast("int")).otherwise(0))
        d = dims.withColumn("salt", F.explode(F.when(F.col("product_id") == 1, F.sequence(F.lit(0), F.lit(SALT - 1)))
                                              .otherwise(F.array(F.lit(0)))))
        joined = f.join(d, ["product_id", "salt"])
    else:
        joined = facts.join(dims, "product_id")
    out = joined.groupBy("category").agg(F.sum("amount").alias("revenue"), F.count("*").alias("lines"))
    rows = sorted((r["category"], str(r["revenue"]), r["lines"]) for r in out.collect())
    elapsed = (time.perf_counter() - t0) * 1000
    return {"variant": name, "wall_ms": round(elapsed, 1), "worst_stage": stage_skew(spark, since), "result": rows}


def main() -> None:
    n = bench_events(5_000_000)
    hot = float(os.environ.get("BENCH_HOT_RATIO", "0.4"))
    spark = build_spark("bench-skew", {
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": os.environ.get("BENCH_SKEW_THRESHOLD", "8MB"),
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": "8MB",
        "spark.sql.shuffle.partitions": os.environ.get("BENCH_SHUFFLE_PARTITIONS", "64"),
    })
    facts = synthetic_orders(spark, n, hot_ratio=hot).select("order_id", "product_id", "amount").cache()
    dims = spark.range(1, 5001).withColumnRenamed("id", "product_id") \
        .withColumn("category", F.concat(F.lit("cat_"), (F.col("product_id") % 20).cast("string"))).cache()
    facts.count()
    dims.count()
    hot_share = facts.where("product_id = 1").count() / n
    variants = [run_variant(spark, "baseline", facts, dims, aqe=False, salted=False),
                run_variant(spark, "aqe_skew_join", facts, dims, aqe=True, salted=False),
                run_variant(spark, "salting", facts, dims, aqe=False, salted=True)]
    results_equal = len({json.dumps(v["result"]) for v in variants}) == 1
    for v in variants:
        v.pop("result")
    write_result("skew", {"params": {"events": n, "hot_ratio": hot, "observed_hot_share": round(hot_share, 3),
                                     "salt_buckets": SALT}, "results_equal_across_variants": results_equal,
                          "variants": variants})
    if not results_equal:
        raise SystemExit("variants returned different results - optimisation changed semantics")


if __name__ == "__main__":
    main()
