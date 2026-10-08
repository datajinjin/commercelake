"""PySpark-level tests (local Spark, no Iceberg/Kafka). Run: pytest -m spark
Checks that the DataFrame implementation matches the pure reference semantics."""
import json

import pytest

pytestmark = pytest.mark.spark
pyspark = pytest.importorskip("pyspark")


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession

    s = (SparkSession.builder.master("local[2]").appName("commercelake-tests")
         .config("spark.sql.session.timeZone", "UTC").config("spark.ui.enabled", "false")
         .config("spark.sql.shuffle.partitions", "2").getOrCreate())
    yield s
    s.stop()


def kafka_row(order_id, op, lsn, status, before_status=None, offset=0, table="orders"):
    after = None if op == "d" else {"order_id": order_id, "customer_id": 3, "status": status,
                                    "total_amount": "100.50", "currency": "KRW",
                                    "created_at": "2024-03-01T10:00:00.123456Z", "updated_at": "2024-03-01T10:00:00Z"}
    before = {"order_id": order_id, "status": before_status or status} if (before_status or op == "d") else None
    value = {"before": before, "after": after, "op": op,
             "source": {"table": table, "lsn": lsn, "ts_ms": 1_709_287_200_000 + lsn, "txId": lsn}}
    return (json.dumps({"order_id": order_id}, separators=(",", ":")).encode(), json.dumps(value).encode(),
            f"commerce.public.{table}", 0, offset)


def kafka_df(spark, rows):
    return spark.createDataFrame(rows, "key BINARY, value BINARY, topic STRING, partition INT, offset BIGINT")


def test_bronze_columns_and_event_id_match_python(spark):
    from spark.common.cdc_logic import parse_debezium_message
    from spark.common.frames import to_bronze_columns

    rows = [kafka_row(7, "u", 500, "PAID", "CREATED", offset=9), (b'{"order_id":7}', None, "commerce.public.orders", 0, 10)]
    out = to_bronze_columns(kafka_df(spark, rows)).collect()
    assert len(out) == 1  # tombstone dropped
    r = out[0]
    py = parse_debezium_message(rows[0][0].decode(), rows[0][1].decode())
    assert r.event_id == py.event_id
    assert (r.operation, r.source_table, r.source_lsn, r.kafka_offset) == ("u", "orders", 500, 9)
    assert json.loads(r.after)["status"] == "PAID" and json.loads(r.before)["status"] == "CREATED"


def test_typed_latest_per_key_matches_reference(spark):
    from spark.common.cdc_logic import apply_events, parse_debezium_message
    from spark.common.frames import bronze_to_typed, latest_per_key, to_bronze_columns

    rows = [kafka_row(1, "c", 10, "CREATED", offset=0), kafka_row(1, "u", 30, "SHIPPED", "PAID", offset=2),
            kafka_row(1, "u", 20, "PAID", "CREATED", offset=1), kafka_row(1, "u", 20, "PAID", "CREATED", offset=5),
            kafka_row(2, "c", 11, "CREATED", offset=0), kafka_row(2, "d", 40, "CREATED", offset=3)]
    bronze = to_bronze_columns(kafka_df(spark, rows))
    got = {r.order_id: (r.status, r._lsn, r._is_deleted) for r in
           latest_per_key(bronze_to_typed(bronze, "orders", []), ("order_id",)).collect()}
    ref = apply_events(parse_debezium_message(k.decode(), v.decode(), p, o) for k, v, _, p, o in rows)
    assert got == {k[0]: (s.values["status"], s.lsn, s.is_deleted) for k, s in ref.items()}
    typed = bronze_to_typed(bronze, "orders", []).where("_op = 'c'").first()
    assert str(typed.total_amount) == "100.50" and typed.created_at is not None


def test_pii_columns_match_reference(spark):
    from spark.common.frames import apply_pii_columns
    from spark.common.pii_policy import apply_pii_policy

    key = b"k"
    row = {"customer_id": 1, "email": "A@example.com", "phone": "010-1234-5678", "full_name": "n",
           "street_address": "s", "city": "Seoul", "region": "Capital"}
    df = spark.createDataFrame([{**row, "_is_deleted": False}, {**row, "customer_id": 2, "_is_deleted": True}])
    out = {r.customer_id: r.asDict() for r in apply_pii_columns(df, "customers", key).collect()}
    ref = apply_pii_policy("customers", row, key)
    assert out[1]["email_hash"] == ref["email_hash"] and out[1]["phone_masked"] == ref["phone_masked"]
    assert "email" not in out[1] and "full_name" not in out[1]
    assert out[2]["email_hash"] is None and out[2]["city"] is None
