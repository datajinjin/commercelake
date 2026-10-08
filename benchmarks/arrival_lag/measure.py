"""Measure cross-topic arrival lag (orders PAID update vs matching payment) from Bronze and
derive the reconciliation grace window. -> benchmarks/results/arrival_lag.json

Two lags are reported per order:
  source_lag_ms  – |payment source ts - PAID source ts|  (application behaviour)
  arrival_lag_ms – |payment ingested_at - PAID ingested_at| (what the lake actually sees)
The grace window is derived from arrival_lag P99 (quality/arrival_lag.py).
"""
from __future__ import annotations

import os

from pyspark.sql import functions as F

from benchmarks.common import write_result
from quality.arrival_lag import lag_summary, recommend_grace_ms
from spark.common.settings import BRONZE_TABLE
from spark.common.spark_session import build_spark


def main() -> None:
    spark = build_spark("measure-arrival-lag")
    b = spark.table(BRONZE_TABLE).dropDuplicates(["event_id"])
    paid = (b.where("source_table = 'orders' AND operation = 'u'")
             .where("get_json_object(after, '$.status') = 'PAID' AND get_json_object(before, '$.status') <> 'PAID'")
             .select(F.get_json_object("after", "$.order_id").cast("bigint").alias("order_id"),
                     F.col("source_ts_ms").alias("o_src"), F.col("ingested_at").alias("o_ing")))
    pay = (b.where("source_table = 'payments' AND operation IN ('c', 'r')")
            .where("get_json_object(after, '$.status') = 'SUCCEEDED'")
            .select(F.get_json_object("after", "$.order_id").cast("bigint").alias("order_id"),
                    F.col("source_ts_ms").alias("p_src"), F.col("ingested_at").alias("p_ing")))
    j = paid.join(pay, "order_id").select(
        F.abs(F.col("p_src") - F.col("o_src")).alias("source_lag_ms"),
        (F.abs(F.unix_millis("p_ing") - F.unix_millis("o_ing"))).alias("arrival_lag_ms"))
    limit = int(os.environ.get("LAG_SAMPLE_LIMIT", "500000"))
    rows = j.limit(limit).collect()
    source = lag_summary([r["source_lag_ms"] for r in rows])
    arrival = lag_summary([r["arrival_lag_ms"] for r in rows])
    safety = float(os.environ.get("GRACE_SAFETY_FACTOR", "2.0"))
    payload = {"pairs": len(rows), "source_lag": source, "arrival_lag": arrival, "safety_factor": safety}
    if arrival.get("count"):
        # arrival lag bounds what the lake observes; source lag is added because the anchor is source time
        p99 = max(arrival["p99_ms"], source["p99_ms"])
        payload["recommended_grace_ms"] = recommend_grace_ms(p99, safety)
    write_result("arrival_lag", payload)


if __name__ == "__main__":
    main()
