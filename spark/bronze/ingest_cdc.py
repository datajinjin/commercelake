"""Continuous Kafka -> Iceberg Bronze ingestion (Spark Structured Streaming).

Runs as a long-lived service (`spark-streaming` in docker-compose), NOT as an Airflow task.
Exactly-once into Bronze relies on the Structured Streaming checkpoint (Kafka offsets) plus
Iceberg's idempotent commit per batch id. Restart = resume from the checkpoint.
"""
from __future__ import annotations

import logging

from spark.common.frames import to_bronze_columns
from spark.common.settings import BRONZE_TABLE, CATALOG, TOPIC_PATTERN, env, kafka_bootstrap
from spark.common.spark_session import build_spark

log = logging.getLogger("bronze")

BRONZE_DDL = f"""
CREATE TABLE IF NOT EXISTS {BRONZE_TABLE} (
    event_id          STRING,
    operation         STRING,
    source_table      STRING,
    source_lsn        BIGINT,
    source_ts_ms      BIGINT,
    source_timestamp  TIMESTAMP,
    tx_id             BIGINT,
    before            STRING,
    after             STRING,
    source            STRING,
    kafka_topic       STRING,
    kafka_partition   INT,
    kafka_offset      BIGINT,
    kafka_key         STRING,
    ingested_at       TIMESTAMP
) USING iceberg
PARTITIONED BY (source_table, days(ingested_at))
TBLPROPERTIES (
    'format-version' = '2',
    'write.target-file-size-bytes' = '134217728',
    'commercelake.layer' = 'bronze',
    'commercelake.pii' = 'restricted'
)
"""


def ensure_bronze(spark) -> None:
    spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CATALOG}.bronze")
    spark.sql(BRONZE_DDL)


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    spark = build_spark("commercelake-bronze-ingest")
    ensure_bronze(spark)
    kafka = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", kafka_bootstrap())
        .option("subscribePattern", TOPIC_PATTERN)
        .option("startingOffsets", "earliest")
        # Fail loudly if Kafka retention deleted data we never read (never silently skip CDC).
        .option("failOnDataLoss", "true")
        .option("maxOffsetsPerTrigger", env("BRONZE_MAX_OFFSETS_PER_TRIGGER", "200000"))
        .load()
    )
    trigger = f"{int(env('BRONZE_TRIGGER_SECONDS', '30'))} seconds"
    query = (
        to_bronze_columns(kafka)
        .writeStream.format("iceberg")
        .outputMode("append")
        .option("checkpointLocation", env("BRONZE_CHECKPOINT_DIR", "/opt/checkpoints/bronze_cdc"))
        .option("fanout-enabled", "true")
        .trigger(processingTime=trigger)
        .queryName("bronze_cdc_ingest")
        .toTable(BRONZE_TABLE)
    )
    log.info("bronze stream started, trigger=%s", trigger)
    query.awaitTermination()


if __name__ == "__main__":
    main()
