"""Live-stack checks. Require `docker compose up` and run inside the spark container:
    docker compose exec spark python3 -m pytest -m integration tests/integration
"""
import json
import os
import subprocess
import sys

import pytest

pytestmark = pytest.mark.integration
ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


def test_orders_topic_partition_invariant():
    r = subprocess.run([sys.executable, "scripts/verify_partitioning.py"], cwd=ROOT, capture_output=True, text=True)
    print(r.stdout)
    assert r.returncode == 0, r.stdout + r.stderr
    assert json.loads(r.stdout.strip().splitlines()[-1])["ok"]


def test_payments_topic_keyed_by_payment_id():
    r = subprocess.run([sys.executable, "scripts/verify_partitioning.py", "--topic", "commerce.public.payments",
                        "--expect-key", "payment_id"], cwd=ROOT, capture_output=True, text=True)
    assert r.returncode == 0, r.stdout + r.stderr


def test_gold_marts_queryable_in_trino():
    trino = pytest.importorskip("trino")
    cur = trino.dbapi.connect(host=os.environ.get("TRINO_HOST", "trino"), port=8080, user="it",
                              catalog="lakehouse", schema="gold").cursor()
    for t in ["daily_sales", "product_performance", "customer_order_metrics", "payment_metrics"]:
        cur.execute(f"SELECT count(*) FROM {t}")
        assert cur.fetchone()[0] >= 0


def test_gold_has_no_direct_pii_columns():
    trino = pytest.importorskip("trino")
    from spark.common.pii_policy import gold_forbidden_columns

    cur = trino.dbapi.connect(host=os.environ.get("TRINO_HOST", "trino"), port=8080, user="it",
                              catalog="lakehouse").cursor()
    cur.execute("SELECT column_name FROM information_schema.columns WHERE table_schema = 'gold'")
    assert not ({r[0] for r in cur.fetchall()} & gold_forbidden_columns())
