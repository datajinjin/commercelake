import hashlib
import json

import pytest

from spark.common.cdc_logic import apply_events, compute_event_id, live_rows, parse_debezium_message

KEY = '{"order_id":7}'
VALUE = json.dumps({
    "before": {"order_id": 7, "status": "CREATED"},
    "after": {"order_id": 7, "status": "PAID", "total_amount": "12500.00"},
    "source": {"table": "orders", "lsn": 24023128, "ts_ms": 1717000000123, "txId": 771},
    "op": "u", "ts_ms": 1717000000456,
})


def test_parse_schemaless_update():
    e = parse_debezium_message(KEY, VALUE, 3, 42)
    assert (e.source_table, e.op, e.lsn, e.source_ts_ms) == ("orders", "u", 24023128, 1717000000123)
    assert e.key == (7,)
    assert e.after["status"] == "PAID" and e.before["status"] == "CREATED"
    assert (e.kafka_partition, e.kafka_offset) == (3, 42)


def test_parse_envelope_with_schema():
    wrapped_v = json.dumps({"schema": {}, "payload": json.loads(VALUE)})
    wrapped_k = json.dumps({"schema": {}, "payload": {"order_id": 7}})
    e = parse_debezium_message(wrapped_k, wrapped_v)
    assert e.key == (7,) and e.op == "u"
    assert e.event_id == parse_debezium_message(KEY, VALUE).event_id


def test_tombstone_is_skipped():
    assert parse_debezium_message(KEY, None) is None


def test_unknown_op_rejected():
    bad = json.loads(VALUE)
    bad["op"] = "t"
    with pytest.raises(ValueError):
        parse_debezium_message(KEY, json.dumps(bad))


def test_event_id_format_matches_spark_expression():
    # Spark: sha2(concat_ws('|', source_table, cast(lsn as string), op, key), 256)
    expected = hashlib.sha256(b"orders|24023128|u|" + KEY.encode()).hexdigest()
    assert compute_event_id("orders", 24023128, "u", KEY) == expected
    assert parse_debezium_message(KEY, VALUE).event_id == expected


def test_insert_update_delete_lifecycle(ev):
    state = apply_events([ev("c", 10), ev("u", 20, status="PAID", before_status="CREATED"),
                          ev("u", 30, status="SHIPPED", before_status="PAID")])
    assert state[(1,)].values["status"] == "SHIPPED" and state[(1,)].lsn == 30
    apply_events([ev("d", 40, status="SHIPPED")], state)
    assert state[(1,)].is_deleted and live_rows(state) == {}


def test_snapshot_read_treated_as_insert(ev):
    state = apply_events([ev("r", 5)])
    assert live_rows(state) == {(1,): state[(1,)].values}
