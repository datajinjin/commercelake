"""Spark job: data-quality rules over Silver/Bronze (metadata in quality/rules.py).

Writes lakehouse.quality.dq_results (append). Exit code 1 with --fail-on-critical if any
CRITICAL rule has violations, so the Airflow task fails visibly.
"""
from __future__ import annotations

import argparse
import logging
import sys
import uuid

from domain.lifecycle import allowed_transition_pairs
from quality.consistency_job import append_or_create
from quality.rules import CRITICAL, RULES
from spark.common.settings import BRONZE_TABLE, QUALITY_NS, SILVER_NS
from spark.common.spark_session import build_spark

log = logging.getLogger("dq")
S = SILVER_NS


def rule_sql() -> dict[str, str]:
    allowed = ", ".join(f"('{a}', '{b}')" for a, b in allowed_transition_pairs())
    return {
        "order_total_non_negative":
            f"SELECT order_id AS k FROM {S}.orders WHERE NOT _is_deleted AND total_amount < 0",
        "quantity_positive":
            f"SELECT order_item_id AS k FROM {S}.order_items WHERE NOT _is_deleted AND quantity <= 0",
        "valid_status_transition": f"""
            SELECT CONCAT(t.order_id, ':', t.prev_status, '->', t.new_status) AS k
            FROM (
              SELECT DISTINCT event_id, get_json_object(after, '$.order_id') AS order_id,
                     get_json_object(before, '$.status') AS prev_status,
                     get_json_object(after, '$.status') AS new_status
              FROM {BRONZE_TABLE}
              WHERE source_table = 'orders' AND operation = 'u'
            ) t
            LEFT ANTI JOIN (SELECT col1 AS prev_status, col2 AS new_status FROM VALUES {allowed}) a
              ON t.prev_status = a.prev_status AND t.new_status = a.new_status
            WHERE t.prev_status <> t.new_status""",
        "payment_consistency":
            f"SELECT CAST(order_id AS STRING) AS k FROM {QUALITY_NS}.order_payment_consistency "
            f"WHERE state = 'VIOLATION'",
        "order_total_matches_items": f"""
            SELECT o.order_id AS k FROM {S}.orders o
            LEFT JOIN (SELECT order_id, SUM(quantity * unit_price) AS s FROM {S}.order_items
                       WHERE NOT _is_deleted GROUP BY order_id) i ON o.order_id = i.order_id
            WHERE NOT o._is_deleted AND ABS(o.total_amount - COALESCE(i.s, 0)) > 0.01""",
        "fk_order_items_order": f"""
            SELECT i.order_item_id AS k FROM {S}.order_items i
            LEFT ANTI JOIN (SELECT order_id FROM {S}.orders WHERE NOT _is_deleted) o ON i.order_id = o.order_id
            WHERE NOT i._is_deleted""",
        "fk_order_items_product": f"""
            SELECT i.order_item_id AS k FROM {S}.order_items i
            LEFT ANTI JOIN {S}.products p ON i.product_id = p.product_id
            WHERE NOT i._is_deleted""",
        "fk_orders_customer": f"""
            SELECT o.order_id AS k FROM {S}.orders o
            LEFT ANTI JOIN {S}.customers c ON o.customer_id = c.customer_id
            WHERE NOT o._is_deleted""",
    }


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--fail-on-critical", action="store_true")
    a = p.parse_args()
    logging.basicConfig(level=logging.INFO)
    spark = build_spark("commercelake-data-quality")
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {QUALITY_NS}")
    run_id = str(uuid.uuid4())
    rows, failed_critical = [], []
    for name, sql in rule_sql().items():
        severity = RULES[name][0]
        df = spark.sql(sql)
        n = df.count()
        sample = [str(r["k"]) for r in df.limit(5).collect()]
        rows.append((run_id, name, severity, n, ",".join(sample)))
        status = "PASS" if n == 0 else "FAIL"
        log.info("%-28s %-8s %s violations=%d sample=%s", name, severity, status, n, sample)
        if n and severity == CRITICAL:
            failed_critical.append(name)
    df = spark.createDataFrame(rows, "run_id STRING, rule STRING, severity STRING, violations BIGINT, sample STRING") \
        .selectExpr("*", "current_timestamp() AS evaluated_at")
    append_or_create(spark, df, f"{QUALITY_NS}.dq_results")
    if failed_critical:
        log.error("critical rules failed: %s", failed_critical)
        return 1 if a.fail_on_critical else 0
    return 0


if __name__ == "__main__":
    sys.exit(main())
