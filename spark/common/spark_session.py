"""SparkSession factory wired to the Iceberg JDBC catalog on MinIO.

Maven packages (Iceberg runtime, Kafka source, PostgreSQL JDBC) are passed by bin/spark-run
via --packages because they must be resolved before the JVM starts.
"""
from __future__ import annotations

from spark.common.settings import CATALOG, env


def build_spark(app_name: str, extra_conf: dict[str, str] | None = None):
    from pyspark.sql import SparkSession

    c = f"spark.sql.catalog.{CATALOG}"
    jdbc_url = (f"jdbc:postgresql://{env('CATALOG_DB_HOST', 'catalog-db')}:"
                f"{env('CATALOG_DB_PORT', '5432')}/{env('CATALOG_DB_NAME', 'iceberg_catalog')}")
    builder = (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.extensions", "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions")
        .config(c, "org.apache.iceberg.spark.SparkCatalog")
        .config(f"{c}.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
        .config(f"{c}.uri", jdbc_url)
        .config(f"{c}.jdbc.user", env("CATALOG_DB_USER", required=True))
        .config(f"{c}.jdbc.password", env("CATALOG_DB_PASSWORD", required=True))
        .config(f"{c}.warehouse", env("ICEBERG_WAREHOUSE", "s3://lakehouse/warehouse"))
        .config(f"{c}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(f"{c}.s3.endpoint", env("S3_ENDPOINT", "http://minio:9000"))
        .config(f"{c}.s3.path-style-access", "true")
        .config(f"{c}.client.region", env("AWS_REGION", "us-east-1"))
        .config("spark.sql.defaultCatalog", CATALOG)
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", env("SPARK_SHUFFLE_PARTITIONS", "16"))
    )
    for key, value in (extra_conf or {}).items():
        builder = builder.config(key, value)
    return builder.getOrCreate()
