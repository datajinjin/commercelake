"""The semantic layer must match the Gold code it documents."""
import re

import pytest

from domain.lifecycle import REVENUE_STATUSES
from semantic import (
    RELIABILITY_LEVELS,
    gold_output_columns,
    load_metrics,
    load_tables,
    output_columns,
    render_metric_sql,
)
from spark.common.pii_policy import gold_forbidden_columns

TABLES = load_tables()["tables"]
METRICS = load_metrics()["metrics"]
CAVEATS = load_metrics()["caveats"]


def test_output_columns_parser():
    sql = """CREATE OR REPLACE TABLE t AS
        SELECT o.a, CAST(o.b AS DATE) AS b_date, COALESCE(i.c, 0) AS c, x
        FROM s o LEFT JOIN (SELECT a, SUM(c) AS c FROM s2 GROUP BY a) i ON o.a = i.a"""
    assert output_columns(sql) == ["a", "b_date", "c", "x"]


def test_every_gold_table_is_documented_with_exact_columns():
    gold = gold_output_columns()
    assert set(TABLES) == set(gold)
    for name, cols in gold.items():
        assert list(TABLES[name]["columns"]) == cols, name


def test_every_column_has_a_description():
    for name, spec in TABLES.items():
        for col, desc in spec["columns"].items():
            assert isinstance(desc, str) and desc.strip(), f"{name}.{col}"


def test_revenue_definition_matches_domain():
    assert set(TABLES["fact_orders"]["revenue_statuses"]) == set(REVENUE_STATUSES)


@pytest.mark.parametrize("name", sorted(METRICS))
def test_metric_references_existing_table_and_columns(name):
    m = METRICS[name]
    assert m["table"] in TABLES
    table_cols = set(TABLES[m["table"]]["columns"])
    assert set(m["columns"]) <= table_cols, set(m["columns"]) - table_cols
    assert f"lakehouse.gold.{m['table']}" in m["sql"]
    sql_tokens = set(re.findall(r"[a-z_]+", m["sql"].lower()))
    assert set(m["columns"]) <= sql_tokens, "declared columns must appear in the SQL"


@pytest.mark.parametrize("name", sorted(METRICS))
def test_metric_metadata(name):
    m = METRICS[name]
    assert m["reliability"] in RELIABILITY_LEVELS
    assert set(m.get("caveats", [])) <= set(CAVEATS)
    if m["reliability"] == "low":
        assert m.get("caveats"), "a low-reliability metric must say why"


@pytest.mark.parametrize("name", sorted(METRICS))
def test_metric_sql_is_read_only_and_pii_free(name):
    sql = METRICS[name]["sql"]
    assert sql.lstrip().upper().startswith("SELECT")
    assert not re.search(r"\b(INSERT|UPDATE|DELETE|MERGE|DROP|CREATE|ALTER)\b", sql, re.IGNORECASE)
    assert not set(re.findall(r"[a-z_]+", sql.lower())) & gold_forbidden_columns()


def test_period_metrics_render_dates():
    sql = render_metric_sql("gross_revenue", "2026-01-01", "2026-01-31")
    assert "DATE '2026-01-01'" in sql and "DATE '2026-01-31'" in sql and "{" not in sql


def test_render_rejects_non_dates():
    with pytest.raises(ValueError):
        render_metric_sql("gross_revenue", "2026-01-01' OR 1=1 --", "2026-01-31")
