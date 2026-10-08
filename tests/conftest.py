from __future__ import annotations

import json

import pytest

from spark.common.cdc_logic import CdcEvent

HMAC_KEY = b"test-only-key"


def make_event(op: str, lsn: int, order_id: int = 1, status: str = "CREATED", before_status: str | None = None,
               offset: int | None = None, table: str = "orders", ts_ms: int | None = None, **extra) -> CdcEvent:
    key_field = {"orders": "order_id", "payments": "payment_id", "customers": "customer_id"}[table]
    row = {key_field: order_id, "status": status, "total_amount": "100.00", **extra}
    before = {key_field: order_id, "status": before_status, "total_amount": "100.00"} if before_status else None
    if op == "d":
        before, row = row, None
    return CdcEvent(
        source_table=table, op=op, lsn=lsn, source_ts_ms=ts_ms if ts_ms is not None else lsn,
        key_json=json.dumps({key_field: order_id}, separators=(",", ":")),
        before=before, after=row, kafka_partition=0, kafka_offset=offset if offset is not None else lsn,
    )


@pytest.fixture
def ev():
    return make_event


@pytest.fixture
def hmac_key():
    return HMAC_KEY
