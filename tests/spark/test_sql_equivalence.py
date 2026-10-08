"""Run the production Spark SQL (consistency job, DQ rules, Gold) against temp views in local
Spark and compare with the pure reference implementations. Iceberg-specific DDL is rewritten
to temp views; the SELECT logic under test is unchanged."""
import json
import re
from decimal import Decimal

import pytest

pytestmark = pytest.mark.spark
pytest.importorskip("pyspark")

from quality.reconciliation import OrderSnapshot, PaymentRecord, classify, reference_time_ms, summarize_payments  # noqa: E402
from spark.common.settings import BRONZE_TABLE, GOLD_NS, QUALITY_NS, SILVER_NS  # noqa: E402


def localize(sql: str) -> str:
    sql = re.sub(r"CREATE OR REPLACE TABLE (\S+) USING iceberg(?: PARTITIONED BY \([^)]*\))? AS",
                 r"CREATE OR REPLACE TEMP VIEW \1 AS", sql)
    for ns, prefix in ((SILVER_NS, "silver_"), (GOLD_NS, "gold_"), (QUALITY_NS, "quality_")):
        sql = sql.replace(f"{ns}.", prefix)
    return sql.replace(BRONZE_TABLE, "bronze_cdc_events")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (SparkSession.builder.master("local[2]").appName("sql-equivalence").config("spark.ui.enabled", "false")
         .config("spark.sql.session.timeZone", "UTC").config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield s
    s.stop()


REF = 10_000_000
ORDERS = [  # order_id, status, total, ts, deleted
    (1, "PAID", "50.00", REF - 1000, False), (2, "PAID", "50.00", REF - 100_000, False),
    (3, "PAID", "50.00", REF - 1000, False), (4, "SHIPPED", "50.00", REF - 1000, False),
    (5, "CREATED", "50.00", REF - 1000, False), (6, "CANCELLED", "50.00", REF - 100_000, False),
    (7, "COMPLETED", "50.00", REF, False), (8, "CREATED", "50.00", REF - 1000, False),
    (9, "PAID", "50.00", REF - 1000, True),
]
PAYMENTS = [  # payment_id, order_id, status, amount, ts, deleted
    (1, 1, "SUCCEEDED", "50.00", REF - 900, False),
    (2, 3, "SUCCEEDED", "50.00", REF - 900, False), (3, 3, "SUCCEEDED", "50.00", REF - 800, False),
    (4, 4, "SUCCEEDED", "49.00", REF - 900, False),
    (5, 5, "SUCCEEDED", "50.00", REF - 200_000, False),
    (6, 6, "SUCCEEDED", "50.00", REF - 100_000, False),
    (7, 7, "FAILED", "50.00", REF - 500, False), (8, 7, "SUCCEEDED", "50.00", REF - 400, False),
    (9, 42, "SUCCEEDED", "10.00", REF - 500_000, False),
    (10, 9, "SUCCEEDED", "50.00", REF - 900, True),
]


def load_silver(spark):
    spark.createDataFrame(
        [(o, s, Decimal(t), ts, d, "2024-03-01 10:00:00") for o, s, t, ts, d in ORDERS],
        "order_id BIGINT, status STRING, total_amount DECIMAL(12,2), _source_ts_ms BIGINT, _is_deleted BOOLEAN, "
        "created_at STRING").selectExpr("*", "CAST(created_at AS TIMESTAMP) AS created_ts") \
        .selectExpr("order_id", "status", "total_amount", "_source_ts_ms", "_is_deleted", "created_ts AS created_at",
                    "created_ts AS updated_at", "3 AS customer_id", "'KRW' AS currency") \
        .createOrReplaceTempView("silver_orders")
    spark.createDataFrame(
        [(p, o, s, Decimal(a), ts, d) for p, o, s, a, ts, d in PAYMENTS],
        "payment_id BIGINT, order_id BIGINT, status STRING, amount DECIMAL(12,2), _source_ts_ms BIGINT, "
        "_is_deleted BOOLEAN").selectExpr("*", "TIMESTAMP '2024-03-01 10:00:00' AS created_at", "'VISA' AS card_brand") \
        .createOrReplaceTempView("silver_payments")


def test_consistency_sql_matches_reference(spark):
    from quality.consistency_job import consistency_sql

    load_silver(spark)
    grace = 60_000
    got = {r.order_id: (r.state, r.reason) for r in spark.sql(localize(consistency_sql(grace))).collect()}
    live_o = {o: OrderSnapshot(o, s, Decimal(t), ts) for o, s, t, ts, d in ORDERS if not d}
    live_p = [PaymentRecord(p, o, s, Decimal(a), ts) for p, o, s, a, ts, d in PAYMENTS if not d]
    ref = reference_time_ms(max(x[3] for x in ORDERS), max(x[4] for x in PAYMENTS))
    expected = {}
    for oid in set(live_o) | {p.order_id for p in live_p}:
        v = classify(live_o.get(oid), summarize_payments(p for p in live_p if p.order_id == oid), ref, grace)
        expected[oid] = (v.state.value, v.reason)
    assert got == expected
    reasons = {r for _, r in got.values()}
    assert {"ok", "payment_missing", "duplicate_charge", "amount_mismatch", "charged_but_order_not_paid",
            "cancelled_but_charged", "orphan_payment"} <= reasons


def test_transition_rule_sql(spark):
    from quality.run_quality import rule_sql

    def ev(eid, oid, a, b):
        return (eid, "orders", "u", json.dumps({"order_id": oid, "status": a}), json.dumps({"order_id": oid, "status": b}))

    rows = [ev("e1", 1, "CREATED", "PAID"), ev("e2", 2, "COMPLETED", "PAID"), ev("e2", 2, "COMPLETED", "PAID"),
            ev("e3", 3, "PAID", "PAID"), ev("e4", 4, "CANCELLED", "SHIPPED")]
    spark.createDataFrame(rows, "event_id STRING, source_table STRING, operation STRING, before STRING, after STRING") \
        .createOrReplaceTempView("bronze_cdc_events")
    got = sorted(r.k for r in spark.sql(localize(rule_sql()["valid_status_transition"])).collect())
    assert got == ["2:COMPLETED->PAID", "4:CANCELLED->SHIPPED"]


def test_gold_statements_run_and_revenue_matches(spark):
    from spark.gold.build_gold import GOLD_STATEMENTS

    load_silver(spark)
    spark.sql("SELECT 3L AS customer_id, 'Seoul' AS city, 'Capital' AS region, TIMESTAMP '2024-01-01 00:00:00' "
              "AS created_at, false AS _is_deleted").createOrReplaceTempView("silver_customers")
    spark.sql("SELECT 1L AS product_id, 'S1' AS sku, 'n' AS name, 'books' AS category, CAST(25 AS DECIMAL(12,2)) "
              "AS price, true AS is_active, false AS _is_deleted").createOrReplaceTempView("silver_products")
    spark.sql("SELECT order_id AS order_item_id, order_id, 1L AS product_id, 2 AS quantity, "
              "CAST(25 AS DECIMAL(12,2)) AS unit_price, _is_deleted FROM silver_orders") \
        .createOrReplaceTempView("silver_order_items")
    for _, sql in GOLD_STATEMENTS:
        spark.sql(localize(sql))
    ds = spark.sql("SELECT * FROM gold_daily_sales").collect()
    live = [o for o in ORDERS if not o[4]]
    revenue = sum(Decimal(t) for _, s, t, _, _ in live if s in ("PAID", "SHIPPED", "COMPLETED"))
    assert len(ds) == 1 and ds[0].orders == len(live) and ds[0].gross_revenue == revenue
    for t in ["dim_customer", "dim_product", "dim_date", "fact_order_items", "product_performance",
              "customer_order_metrics", "payment_metrics"]:
        assert spark.sql(f"SELECT count(*) FROM gold_{t}").collect()[0][0] > 0
