"""DataFrame transformations shared by the Spark jobs (unit-tested with local PySpark).

These mirror spark/common/cdc_logic.py and spark/common/pii_policy.py.
"""
from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from spark.common.pii_policy import POLICY, mask_phone, pseudonymize_email, silver_columns
from spark.common.table_specs import TABLE_SPECS


def _unwrap_json(col):
    wrapped = F.get_json_object(col, "$.payload")
    return F.when(wrapped.isNotNull(), wrapped).otherwise(col)


def to_bronze_columns(kafka_df: DataFrame) -> DataFrame:
    """Kafka source rows -> Bronze CDC rows. Tombstones (null value) are dropped."""
    value = F.col("value").cast("string")
    key = _unwrap_json(F.col("key").cast("string"))
    payload = _unwrap_json(value)
    op = F.get_json_object(payload, "$.op")
    table = F.get_json_object(payload, "$.source.table")
    lsn = F.get_json_object(payload, "$.source.lsn").cast("bigint")
    ts_ms = F.get_json_object(payload, "$.source.ts_ms").cast("bigint")
    return kafka_df.where(F.col("value").isNotNull()).select(
        F.sha2(F.concat_ws("|", table, lsn.cast("string"), op, key), 256).alias("event_id"),
        op.alias("operation"),
        table.alias("source_table"),
        lsn.alias("source_lsn"),
        ts_ms.alias("source_ts_ms"),
        F.timestamp_millis(ts_ms).alias("source_timestamp"),
        F.get_json_object(payload, "$.source.txId").cast("bigint").alias("tx_id"),
        F.get_json_object(payload, "$.before").alias("before"),
        F.get_json_object(payload, "$.after").alias("after"),
        F.get_json_object(payload, "$.source").alias("source"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").cast("int").alias("kafka_partition"),
        F.col("offset").cast("bigint").alias("kafka_offset"),
        key.alias("kafka_key"),
        F.current_timestamp().alias("ingested_at"),
    )


def bronze_to_typed(bronze: DataFrame, table: str, extra_columns: list[str]) -> DataFrame:
    """Bronze rows of one table -> typed source columns + CDC metadata (pre-PII)."""
    spec = TABLE_SPECS[table]
    payload = F.coalesce(F.col("after"), F.col("before"))
    cols = [F.get_json_object(payload, f"$.{c}").cast(t).alias(c) for c, t in spec.columns]
    cols += [F.get_json_object(payload, f"$.{c}").alias(c) for c in extra_columns]
    meta = [
        F.col("source_lsn").alias("_lsn"),
        F.col("source_ts_ms").alias("_source_ts_ms"),
        F.col("operation").alias("_op"),
        (F.col("operation") == "d").alias("_is_deleted"),
        F.col("event_id").alias("_event_id"),
        F.col("kafka_offset").alias("_kafka_offset"),
    ]
    return bronze.dropDuplicates(["event_id"]).select(*cols, *meta)


def latest_per_key(df: DataFrame, pk: tuple[str, ...]) -> DataFrame:
    """Keep the max (_lsn, _kafka_offset) row per primary key."""
    w = Window.partitionBy(*pk).orderBy(F.col("_lsn").desc(), F.col("_kafka_offset").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn", "_kafka_offset")


def apply_pii_columns(df: DataFrame, table: str, hmac_key: bytes) -> DataFrame:
    """Apply the Silver PII policy using the same Python functions as the reference tests."""
    spec = TABLE_SPECS[table]
    policy = POLICY.get(table, {})
    key = bytes(hmac_key)
    email_udf = F.udf(lambda v: pseudonymize_email(v, key), T.StringType())
    phone_udf = F.udf(mask_phone, T.StringType())
    out = df
    for col, (_cls, action, new_name) in policy.items():
        if action == "drop":
            out = out.drop(col)
        elif action == "hmac_sha256":
            out = out.withColumn(new_name, email_udf(F.col(col))).drop(col)
        elif action == "mask_phone":
            out = out.withColumn(new_name, phone_udf(F.col(col))).drop(col)
    if spec.pii_restricted:
        data_cols = [c for c, _ in silver_columns(table) if c not in spec.pk and c in out.columns]
        for c in data_cols:
            out = out.withColumn(c, F.when(F.col("_is_deleted"), F.lit(None)).otherwise(F.col(c)))
    return out
