"""Helpers shared by CommerceLake DAGs.

Airflow only triggers batch/maintenance Spark jobs inside the long-running `spark` container
(`docker exec`). It never starts/stops Kafka, Debezium or the Bronze streaming job.
"""
from __future__ import annotations

import os
from datetime import datetime, timedelta

SPARK_CONTAINER = os.environ.get("SPARK_CONTAINER", "commercelake-spark")

DEFAULT_ARGS = {
    "owner": "commercelake",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}
START_DATE = datetime(2024, 1, 1)


def spark_job(script: str, *args: str) -> str:
    return f"docker exec {SPARK_CONTAINER} bash /opt/commercelake/bin/spark-run {script} {' '.join(args)}".strip()


def python_job(script: str, *args: str) -> str:
    return f"docker exec {SPARK_CONTAINER} python3 /opt/commercelake/{script} {' '.join(args)}".strip()
