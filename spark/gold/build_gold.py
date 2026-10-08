"""Silver -> Gold: star schema + analytical marts (idempotent CREATE OR REPLACE).

Star schema
  dim_customer, dim_product, dim_date
  fact_orders (grain: one order), fact_order_items (grain: one order line)
Marts
  daily_sales, product_performance, customer_order_metrics, payment_metrics

Gold is analytics-safe: no direct PII and no contact pseudonyms (email_hash/phone_masked stay
in Silver). tests/unit/test_gold_sql.py asserts that no forbidden column name appears here.
Revenue = orders in domain.lifecycle.REVENUE_STATUSES (shared with the OLTP reconciliation).
"""
from __future__ import annotations

import logging

from domain.lifecycle import REVENUE_STATUSES
from spark.common.settings import GOLD_NS, SILVER_NS
from spark.common.spark_session import build_spark

log = logging.getLogger("gold")
S, G = SILVER_NS, GOLD_NS
REVENUE_IN = ", ".join(f"'{s}'" for s in sorted(REVENUE_STATUSES))

GOLD_STATEMENTS: list[tuple[str, str]] = [
    ("dim_customer", f"""
        CREATE OR REPLACE TABLE {G}.dim_customer USING iceberg AS
        SELECT customer_id, city, region, CAST(created_at AS DATE) AS signup_date, _is_deleted AS is_deleted
        FROM {S}.customers"""),
    ("dim_product", f"""
        CREATE OR REPLACE TABLE {G}.dim_product USING iceberg AS
        SELECT product_id, sku, name, category, price AS current_price, is_active, _is_deleted AS is_deleted
        FROM {S}.products"""),
    ("fact_orders", f"""
        CREATE OR REPLACE TABLE {G}.fact_orders USING iceberg PARTITIONED BY (order_date) AS
        SELECT o.order_id, o.customer_id, CAST(o.created_at AS DATE) AS order_date, o.status,
               o.total_amount, o.currency,
               COALESCE(i.item_count, 0) AS item_count,
               COALESCE(i.items_amount, CAST(0 AS DECIMAL(22,2))) AS items_amount,
               o.status IN ({REVENUE_IN}) AS is_revenue,
               o.created_at, o.updated_at
        FROM {S}.orders o
        LEFT JOIN (
            SELECT order_id, SUM(quantity) AS item_count, SUM(quantity * unit_price) AS items_amount
            FROM {S}.order_items WHERE NOT _is_deleted GROUP BY order_id
        ) i ON o.order_id = i.order_id
        WHERE NOT o._is_deleted"""),
    ("fact_order_items", f"""
        CREATE OR REPLACE TABLE {G}.fact_order_items USING iceberg PARTITIONED BY (order_date) AS
        SELECT i.order_item_id, i.order_id, i.product_id, p.category, f.order_date, f.status AS order_status,
               f.is_revenue, i.quantity, i.unit_price, i.quantity * i.unit_price AS line_amount
        FROM {S}.order_items i
        JOIN {G}.fact_orders f ON i.order_id = f.order_id
        LEFT JOIN {G}.dim_product p ON i.product_id = p.product_id
        WHERE NOT i._is_deleted"""),
    ("dim_date", f"""
        CREATE OR REPLACE TABLE {G}.dim_date USING iceberg AS
        SELECT d AS date_key, year(d) AS year, month(d) AS month, dayofmonth(d) AS day,
               dayofweek(d) AS day_of_week, dayofweek(d) IN (1, 7) AS is_weekend
        FROM (SELECT explode(sequence(min(order_date), max(order_date), INTERVAL 1 DAY)) AS d
              FROM {G}.fact_orders)"""),
    ("daily_sales", f"""
        CREATE OR REPLACE TABLE {G}.daily_sales USING iceberg AS
        SELECT order_date,
               COUNT(*) AS orders,
               SUM(CASE WHEN is_revenue THEN 1 ELSE 0 END) AS revenue_orders,
               SUM(CASE WHEN is_revenue THEN total_amount ELSE 0 END) AS gross_revenue,
               SUM(CASE WHEN status = 'CANCELLED' THEN 1 ELSE 0 END) AS cancelled_orders,
               CAST(SUM(CASE WHEN is_revenue THEN total_amount ELSE 0 END)
                    / NULLIF(SUM(CASE WHEN is_revenue THEN 1 ELSE 0 END), 0) AS DECIMAL(14,2)) AS avg_order_value
        FROM {G}.fact_orders GROUP BY order_date"""),
    ("product_performance", f"""
        CREATE OR REPLACE TABLE {G}.product_performance USING iceberg AS
        SELECT product_id, category, SUM(quantity) AS units_sold, SUM(line_amount) AS revenue,
               COUNT(DISTINCT order_id) AS orders
        FROM {G}.fact_order_items WHERE is_revenue GROUP BY product_id, category"""),
    ("customer_order_metrics", f"""
        CREATE OR REPLACE TABLE {G}.customer_order_metrics USING iceberg AS
        SELECT f.customer_id, c.region,
               COUNT(*) AS orders,
               SUM(CASE WHEN f.is_revenue THEN 1 ELSE 0 END) AS revenue_orders,
               SUM(CASE WHEN f.is_revenue THEN f.total_amount ELSE 0 END) AS lifetime_value,
               MIN(f.order_date) AS first_order_date, MAX(f.order_date) AS last_order_date
        FROM {G}.fact_orders f LEFT JOIN {G}.dim_customer c ON f.customer_id = c.customer_id
        GROUP BY f.customer_id, c.region"""),
    ("payment_metrics", f"""
        CREATE OR REPLACE TABLE {G}.payment_metrics USING iceberg AS
        SELECT CAST(created_at AS DATE) AS payment_date, card_brand, status,
               COUNT(*) AS payments, SUM(amount) AS amount
        FROM {S}.payments WHERE NOT _is_deleted
        GROUP BY CAST(created_at AS DATE), card_brand, status"""),
]


def build_gold(spark) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {G}")
    for name, sql in GOLD_STATEMENTS:
        log.info("building %s.%s", G, name)
        spark.sql(sql)


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    build_gold(build_spark("commercelake-gold-build"))


if __name__ == "__main__":
    main()
