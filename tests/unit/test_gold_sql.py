import re

from spark.common.pii_policy import gold_forbidden_columns
from spark.gold.build_gold import GOLD_STATEMENTS


def test_required_marts_exist():
    names = {n for n, _ in GOLD_STATEMENTS}
    assert {"daily_sales", "product_performance", "customer_order_metrics", "payment_metrics",
            "fact_orders", "fact_order_items", "dim_customer", "dim_product", "dim_date"} <= names


def test_gold_never_selects_pii_or_pseudonyms():
    for name, sql in GOLD_STATEMENTS:
        tokens = set(re.findall(r"[a-z_]+", sql.lower()))
        leaked = tokens & gold_forbidden_columns()
        assert not leaked, f"{name} references {leaked}"


def test_gold_filters_tombstones():
    sql = dict(GOLD_STATEMENTS)
    assert "NOT o._is_deleted" in sql["fact_orders"]
    assert "NOT _is_deleted" in sql["payment_metrics"]


def test_dependency_order():
    order = [n for n, _ in GOLD_STATEMENTS]
    assert order.index("fact_orders") < order.index("fact_order_items") < order.index("product_performance")
    assert order.index("dim_customer") < order.index("customer_order_metrics")
