"""Runtime settings shared by Spark jobs, quality jobs and scripts (all from env vars)."""
from __future__ import annotations

import os

CATALOG = "lakehouse"
BRONZE_TABLE = f"{CATALOG}.bronze.cdc_events"
SILVER_NS = f"{CATALOG}.silver"
GOLD_NS = f"{CATALOG}.gold"
QUALITY_NS = f"{CATALOG}.quality"
BENCH_NS = f"{CATALOG}.bench"
TOPIC_PATTERN = r"commerce\.public\..*"
ORDERS_TOPIC = "commerce.public.orders"
PAYMENTS_TOPIC = "commerce.public.payments"


def env(name: str, default: str | None = None, required: bool = False) -> str | None:
    value = os.environ.get(name, default)
    if required and not value:
        raise RuntimeError(f"missing required environment variable {name}")
    return value


def kafka_bootstrap() -> str:
    return env("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")


def pii_hmac_key() -> bytes:
    return env("PII_HMAC_KEY", required=True).encode()
