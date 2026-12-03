"""Semantic layer: Gold table catalog + business metric definitions.

Humans and LLM agents read the same definitions (tables.yaml, metrics.yaml). This module loads
them and derives Gold output columns from spark/gold/build_gold.py, so tests can check that
the documentation cannot drift from the code.
"""
from __future__ import annotations

import re
from functools import cache
from pathlib import Path
from typing import Any

import yaml

SEMANTIC_DIR = Path(__file__).resolve().parent
RELIABILITY_LEVELS = ("high", "medium", "low")


@cache
def load_tables() -> dict[str, Any]:
    return yaml.safe_load((SEMANTIC_DIR / "tables.yaml").read_text(encoding="utf-8"))


@cache
def load_metrics() -> dict[str, Any]:
    return yaml.safe_load((SEMANTIC_DIR / "metrics.yaml").read_text(encoding="utf-8"))


def _split_top_level(text: str, sep: str = ",") -> list[str]:
    parts, depth, buf = [], 0, []
    for ch in text:
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        if ch == sep and depth == 0:
            parts.append("".join(buf))
            buf = []
        else:
            buf.append(ch)
    parts.append("".join(buf))
    return [p.strip() for p in parts if p.strip()]


def _top_level_select_list(sql: str) -> str:
    """Text between the outermost SELECT and its FROM (parentheses-aware)."""
    upper = sql.upper()
    start = upper.index("SELECT") + len("SELECT")
    depth = 0
    for i in range(start, len(sql)):
        ch = sql[i]
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
        elif depth == 0 and re.match(r"\bFROM\b", upper[i:i + 5]) and not sql[i - 1].isalnum():
            return sql[start:i]
    raise ValueError("no top-level FROM found")


def output_columns(sql: str) -> list[str]:
    """Output column names of a CREATE ... AS SELECT statement."""
    cols = []
    for expr in _split_top_level(_top_level_select_list(sql)):
        alias = re.search(r"\bAS\s+([A-Za-z_][A-Za-z0-9_]*)\s*$", expr, re.IGNORECASE)
        if alias:
            cols.append(alias.group(1).lower())
        else:
            cols.append(expr.split(".")[-1].strip().lower())
    return cols


def gold_output_columns() -> dict[str, list[str]]:
    from spark.gold.build_gold import GOLD_STATEMENTS

    return {name: output_columns(sql) for name, sql in GOLD_STATEMENTS}


def render_metric_sql(name: str, start_date: str, end_date: str) -> str:
    """Fill {start_date}/{end_date} with DATE literals (ISO yyyy-mm-dd only)."""
    for value in (start_date, end_date):
        if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            raise ValueError(f"expected yyyy-mm-dd, got {value!r}")
    sql = load_metrics()["metrics"][name]["sql"]
    return sql.replace("{start_date}", f"DATE '{start_date}'").replace("{end_date}", f"DATE '{end_date}'")
