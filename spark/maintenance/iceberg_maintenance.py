"""Iceberg table maintenance (run by the `iceberg_maintenance` Airflow DAG).

* rewrite_data_files          – compaction of small files (streaming + MERGE produce many)
* rewrite_position_delete_files – merge-on-read Silver tables accumulate delete files
* expire_snapshots            – bounds metadata growth; limits time-travel horizon
* remove_orphan_files (opt-in) – needs prefix listing on the FileIO; verify on your setup first
"""
from __future__ import annotations

import argparse
import logging

from spark.common.settings import CATALOG
from spark.common.spark_session import build_spark

log = logging.getLogger("maintenance")

TABLES = [
    "bronze.cdc_events",
    "silver.customers", "silver.products", "silver.orders", "silver.order_items", "silver.payments",
    "gold.fact_orders", "gold.fact_order_items",
]
MOR_TABLES = [t for t in TABLES if t.startswith("silver.")]


def table_exists(spark, table: str) -> bool:
    ns, name = table.split(".")
    return spark.sql(f"SHOW TABLES IN {CATALOG}.{ns}").where(f"tableName = '{name}'").count() > 0


def run(spark, target_file_mb: int, retain_last: int, expire_older_than_hours: int, orphans: bool) -> None:
    target_bytes = target_file_mb * 1024 * 1024
    for t in TABLES:
        if not table_exists(spark, t):
            log.info("skip %s (does not exist yet)", t)
            continue
        log.info("compacting %s", t)
        spark.sql(f"""CALL {CATALOG}.system.rewrite_data_files(
            table => '{t}',
            options => map('target-file-size-bytes', '{target_bytes}', 'min-input-files', '5',
                           'partial-progress.enabled', 'true'))""").show(truncate=False)
        if t in MOR_TABLES:
            spark.sql(f"CALL {CATALOG}.system.rewrite_position_delete_files(table => '{t}')").show(truncate=False)
        spark.sql(f"""CALL {CATALOG}.system.expire_snapshots(
            table => '{t}',
            older_than => current_timestamp() - INTERVAL {expire_older_than_hours} HOURS,
            retain_last => {retain_last})""").show(truncate=False)
        if orphans:
            spark.sql(f"""CALL {CATALOG}.system.remove_orphan_files(
                table => '{t}', older_than => current_timestamp() - INTERVAL 3 DAYS)""").show(truncate=False)


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("--target-file-mb", type=int, default=128)
    p.add_argument("--retain-last", type=int, default=20)
    p.add_argument("--expire-older-than-hours", type=int, default=72)
    p.add_argument("--orphans", action="store_true")
    a = p.parse_args()
    logging.basicConfig(level=logging.INFO)
    run(build_spark("commercelake-iceberg-maintenance"), a.target_file_mb, a.retain_last,
        a.expire_older_than_hours, a.orphans)


if __name__ == "__main__":
    main()
