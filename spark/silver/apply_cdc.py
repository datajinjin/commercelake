"""Bronze -> Silver: rebuild current state from CDC with an LSN guard (batch job).

    python-equivalent semantics: spark/common/cdc_logic.py

Per table:
  1. read Bronze rows for the table (incremental with overlap, or --full for replay/backfill,
     optionally pinned to a Bronze snapshot via --bronze-snapshot-id)
  2. plan schema evolution (add STRING columns / quarantine on PII tables)
  3. dedupe by event_id, keep max (lsn, offset) per key
  4. apply the PII policy
  5. MERGE ... WHEN MATCHED AND s._lsn > t._lsn  -> stale/duplicate events can never win
     deletes are soft (tombstones keep the LSN so a stale event cannot resurrect a row)

Running it twice over the same Bronze input leaves Silver unchanged (idempotent).
"""
from __future__ import annotations

import argparse
import logging

from pyspark.sql import functions as F

from spark.common.frames import apply_pii_columns, bronze_to_typed, latest_per_key
from spark.common.pii_policy import silver_columns
from spark.common.schema_evolution import plan_schema_evolution
from spark.common.settings import BRONZE_TABLE, SILVER_NS, pii_hmac_key
from spark.common.spark_session import build_spark
from spark.common.table_specs import META_COLUMNS, TABLE_SPECS

log = logging.getLogger("silver")
STATE_TABLE = f"{SILVER_NS}._apply_state"


def base_columns(table: str) -> list[tuple[str, str]]:
    return silver_columns(table) + list(META_COLUMNS)


def ensure_silver_table(spark, table: str) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {SILVER_NS}")
    cols = ",\n  ".join(f"`{c}` {t.upper()}" for c, t in base_columns(table))
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {SILVER_NS}.{table} (
          {cols}
        ) USING iceberg
        TBLPROPERTIES (
          'format-version' = '2',
          'write.merge.mode' = 'merge-on-read',
          'write.update.mode' = 'merge-on-read',
          'write.delete.mode' = 'merge-on-read',
          'commercelake.layer' = 'silver'
        )""")
    spark.sql(f"""
        CREATE TABLE IF NOT EXISTS {STATE_TABLE} (
          source_table STRING, max_ingested_at TIMESTAMP, bronze_snapshot_id BIGINT, updated_at TIMESTAMP
        ) USING iceberg""")


def _watermark(spark, table: str):
    rows = spark.sql(f"SELECT max_ingested_at FROM {STATE_TABLE} WHERE source_table = '{table}'").collect()
    return rows[0][0] if rows else None


def current_bronze_snapshot(spark) -> int | None:
    rows = spark.sql(
        f"SELECT snapshot_id FROM {BRONZE_TABLE}.snapshots ORDER BY committed_at DESC LIMIT 1").collect()
    return rows[0][0] if rows else None


def apply_table(spark, table: str, *, full: bool = False, bronze_snapshot_id: int | None = None,
                overlap_minutes: int = 15) -> dict:
    spec = TABLE_SPECS[table]
    target = f"{SILVER_NS}.{table}"
    ensure_silver_table(spark, table)

    reader = spark.read.format("iceberg")
    if bronze_snapshot_id is not None:
        reader = reader.option("snapshot-id", str(bronze_snapshot_id))
    bronze = reader.load(BRONZE_TABLE).where(F.col("source_table") == table)
    if not full:
        wm = _watermark(spark, table)
        if wm is not None:
            # Overlap re-reads recent rows: a late-committing micro-batch may carry an older
            # ingested_at. Re-reading is harmless because the MERGE is idempotent.
            bronze = bronze.where(F.col("ingested_at") >= F.lit(wm) - F.expr(f"INTERVAL {overlap_minutes} MINUTES"))
    bronze = bronze.cache()
    stats = bronze.agg(F.count("*").alias("n"), F.max("ingested_at").alias("max_ing")).collect()[0]
    if stats["n"] == 0:
        bronze.unpersist()
        log.info("%s: no bronze rows to apply", table)
        return {"table": table, "bronze_rows": 0}

    # --- schema evolution -------------------------------------------------------------
    observed = [r[0] for r in bronze.select(
        F.explode(F.json_object_keys(F.coalesce("after", "before"))).alias("k")).distinct().collect()]
    base_names = {c for c, _ in base_columns(table)}
    already = [c for c in spark.table(target).columns if c not in base_names]
    plan = plan_schema_evolution(spec.column_names, already, observed, spec.pii_restricted)
    for col in plan.add:
        log.warning("%s: schema evolution -> adding column %s STRING", table, col)
        spark.sql(f"ALTER TABLE {target} ADD COLUMN `{col}` STRING")
    if plan.quarantine:
        log.warning("%s: QUARANTINED new upstream columns %s (PII-restricted table; update "
                    "spark/common/pii_policy.py before they can reach Silver)", table, plan.quarantine)
    if plan.rejected:
        log.error("%s: rejected unsafe column names %s", table, plan.rejected)

    # --- CDC application ----------------------------------------------------------------
    typed = bronze_to_typed(bronze, table, already + plan.add)
    latest = latest_per_key(typed, spec.pk)
    final = apply_pii_columns(latest, table, pii_hmac_key()).withColumn("_applied_at", F.current_timestamp())
    final = final.select(*spark.table(target).columns)
    final.createOrReplaceTempView("silver_src")
    on = " AND ".join(f"t.`{k}` = s.`{k}`" for k in spec.pk)
    spark.sql(f"""
        MERGE INTO {target} t
        USING silver_src s
        ON {on}
        WHEN MATCHED AND s._lsn > t._lsn THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

    snap = bronze_snapshot_id if bronze_snapshot_id is not None else current_bronze_snapshot(spark)
    spark.createDataFrame([(table, stats["max_ing"], snap)],
                          "source_table STRING, max_ingested_at TIMESTAMP, bronze_snapshot_id BIGINT") \
        .withColumn("updated_at", F.current_timestamp()).createOrReplaceTempView("state_src")
    spark.sql(f"""
        MERGE INTO {STATE_TABLE} t USING state_src s ON t.source_table = s.source_table
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)
    bronze.unpersist()
    result = {"table": table, "bronze_rows": stats["n"], "added_columns": plan.add,
              "quarantined_columns": plan.quarantine}
    log.info("applied %s", result)
    return result


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--tables", nargs="*", default=list(TABLE_SPECS))
    parser.add_argument("--full", action="store_true", help="replay ALL bronze rows (backfill)")
    parser.add_argument("--rebuild", action="store_true",
                        help="drop Silver tables first, then replay all Bronze (proves Bronze is sufficient)")
    parser.add_argument("--bronze-snapshot-id", type=int, default=None)
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO)
    spark = build_spark("commercelake-silver-apply")
    if args.rebuild:
        for t in args.tables:
            spark.sql(f"DROP TABLE IF EXISTS {SILVER_NS}.{t}")
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {SILVER_NS}")
        spark.sql(f"DROP TABLE IF EXISTS {STATE_TABLE}")
    for t in args.tables:
        apply_table(spark, t, full=args.full or args.rebuild, bronze_snapshot_id=args.bronze_snapshot_id)


if __name__ == "__main__":
    main()
