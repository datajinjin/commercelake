"""Spark job: orders <-> payments eventual-consistency reconciliation.

Same decision table as quality/reconciliation.py (pure, unit-tested). Output:
  lakehouse.quality.order_payment_consistency  (one row per order / orphan payment)
  lakehouse.quality.consistency_runs           (append-only run summary)
"""
from __future__ import annotations

import argparse
import json
import logging
import sys

from domain.lifecycle import PAID_FAMILY
from quality.arrival_lag import resolve_grace_ms
from spark.common.settings import QUALITY_NS, SILVER_NS, env
from spark.common.spark_session import build_spark

log = logging.getLogger("consistency")
PAID_IN = ", ".join(f"'{s}'" for s in sorted(PAID_FAMILY))


def consistency_sql(grace_ms: int) -> str:
    within = "(ref.ref_ms - {anchor}) <= " + str(grace_ms)
    return f"""
WITH o AS (
  SELECT order_id, status, total_amount, _source_ts_ms AS order_ts FROM {SILVER_NS}.orders WHERE NOT _is_deleted
),
p AS (
  SELECT order_id,
         COUNT(*) AS total_count,
         SUM(CASE WHEN status = 'SUCCEEDED' THEN 1 ELSE 0 END) AS succeeded_count,
         SUM(CASE WHEN status = 'SUCCEEDED' THEN amount END) AS succeeded_amount,
         MIN(_source_ts_ms) AS first_payment_ts,
         MIN(CASE WHEN status = 'SUCCEEDED' THEN _source_ts_ms END) AS first_succeeded_ts
  FROM {SILVER_NS}.payments WHERE NOT _is_deleted GROUP BY order_id
),
ref AS (
  SELECT LEAST((SELECT MAX(_source_ts_ms) FROM {SILVER_NS}.orders),
               (SELECT MAX(_source_ts_ms) FROM {SILVER_NS}.payments)) AS ref_ms
),
j AS (
  SELECT COALESCE(o.order_id, p.order_id) AS order_id, o.status, o.total_amount, o.order_ts,
         COALESCE(p.total_count, 0) AS total_count, COALESCE(p.succeeded_count, 0) AS succeeded_count,
         p.succeeded_amount, p.first_payment_ts, p.first_succeeded_ts
  FROM o FULL OUTER JOIN p ON o.order_id = p.order_id
),
c AS (
  SELECT j.*, ref.ref_ms,
    CASE
      WHEN j.status IS NULL THEN
        CASE WHEN {within.format(anchor='j.first_payment_ts')} THEN 'PENDING|order_not_arrived'
             ELSE 'VIOLATION|orphan_payment' END
      WHEN j.status IN ({PAID_IN}) THEN
        CASE WHEN j.succeeded_count = 0 THEN
                  CASE WHEN {within.format(anchor='j.order_ts')} THEN 'PENDING|payment_not_arrived'
                       ELSE 'VIOLATION|payment_missing' END
             WHEN j.succeeded_count > 1 THEN 'VIOLATION|duplicate_charge'
             WHEN j.succeeded_amount <> j.total_amount THEN 'VIOLATION|amount_mismatch'
             ELSE 'CONSISTENT|ok' END
      WHEN j.status = 'CREATED' THEN
        CASE WHEN j.succeeded_count > 0 THEN
                  CASE WHEN {within.format(anchor='j.first_succeeded_ts')} THEN 'PENDING|order_update_pending'
                       ELSE 'VIOLATION|charged_but_order_not_paid' END
             ELSE 'CONSISTENT|ok' END
      WHEN j.status = 'CANCELLED' THEN
        CASE WHEN j.succeeded_count > 0 THEN
                  CASE WHEN {within.format(anchor='j.order_ts')} THEN 'PENDING|refund_pending'
                       ELSE 'VIOLATION|cancelled_but_charged' END
             ELSE 'CONSISTENT|ok' END
      ELSE CONCAT('VIOLATION|unknown_status:', j.status)
    END AS verdict
  FROM j CROSS JOIN ref
)
SELECT order_id, status, total_amount, succeeded_count, succeeded_amount,
       split(verdict, '[|]')[0] AS state, split(verdict, '[|]')[1] AS reason,
       ref_ms AS reference_ts_ms, {grace_ms} AS grace_ms, current_timestamp() AS evaluated_at
FROM c
"""


def append_or_create(spark, df, table: str) -> None:
    if spark.catalog.tableExists(table):
        df.writeTo(table).append()
    else:
        df.writeTo(table).using("iceberg").create()


def run(spark, grace_ms: int, grace_source: str) -> dict:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {QUALITY_NS}")
    result = spark.sql(consistency_sql(grace_ms))
    result.writeTo(f"{QUALITY_NS}.order_payment_consistency").using("iceberg").createOrReplace()
    counts = {r["state"]: r["n"] for r in spark.sql(
        f"SELECT state, COUNT(*) AS n FROM {QUALITY_NS}.order_payment_consistency GROUP BY state").collect()}
    reasons = {f'{r["state"]}:{r["reason"]}': r["n"] for r in spark.sql(
        f"SELECT state, reason, COUNT(*) AS n FROM {QUALITY_NS}.order_payment_consistency "
        f"WHERE state <> 'CONSISTENT' GROUP BY state, reason").collect()}
    summary = {"grace_ms": grace_ms, "grace_source": grace_source, "counts": counts, "reasons": reasons}
    run_row = spark.createDataFrame([(json.dumps(summary),)], "summary STRING") \
        .selectExpr("current_timestamp() AS evaluated_at", "summary")
    append_or_create(spark, run_row, f"{QUALITY_NS}.consistency_runs")
    return summary


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--fail-on-violation", action="store_true")
    a = p.parse_args()
    logging.basicConfig(level=logging.INFO)
    grace_ms, source = resolve_grace_ms(env("GRACE_WINDOW_MS"))
    summary = run(build_spark("commercelake-consistency"), grace_ms, source)
    print(json.dumps(summary, indent=2))
    if a.fail_on_violation and summary["counts"].get("VIOLATION", 0) > 0:
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
