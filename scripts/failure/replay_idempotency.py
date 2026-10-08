"""Failure scenarios 5+6: backfill/replay and idempotency.

Pins the current Bronze snapshot (Iceberg time travel), replays ALL of it into Silver twice,
and compares a content fingerprint of every Silver table after each replay. Pinning the
snapshot makes the check valid even while the streaming job keeps appending to Bronze.
Pause the `silver_apply` Airflow DAG while this runs.
"""
from __future__ import annotations

import sys

from spark.common.settings import SILVER_NS
from spark.common.spark_session import build_spark
from spark.common.table_specs import TABLE_SPECS
from spark.silver.apply_cdc import apply_table, current_bronze_snapshot


def fingerprint(spark, table: str) -> tuple[int, int]:
    cols = [c for c in spark.table(f"{SILVER_NS}.{table}").columns if c != "_applied_at"]
    expr = "xxhash64(" + ", ".join(f"`{c}`" for c in cols) + ")"
    row = spark.sql(f"SELECT COUNT(*) AS n, COALESCE(SUM({expr}), 0) AS h FROM {SILVER_NS}.{table}").collect()[0]
    return row["n"], row["h"]


def main() -> int:
    spark = build_spark("replay-idempotency")
    snap = current_bronze_snapshot(spark)
    print(f"pinned bronze snapshot {snap}")
    ok = True
    for t in TABLE_SPECS:
        apply_table(spark, t, full=True, bronze_snapshot_id=snap)
        first = fingerprint(spark, t)
        apply_table(spark, t, full=True, bronze_snapshot_id=snap)
        second = fingerprint(spark, t)
        same = first == second
        ok &= same
        print(f"{t:<12} rows={first[0]:<8} fingerprint_1={first[1]} fingerprint_2={second[1]} "
              f"{'IDEMPOTENT' if same else 'CHANGED'}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
