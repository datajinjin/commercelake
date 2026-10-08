"""Failure scenario 4: upstream schema change while CDC is running.

  orders.coupon_code TEXT     -> normal table: Silver adds `coupon_code STRING` automatically
  customers.birth_year INT    -> PII-restricted table: column is QUARANTINED (logged, not
                                 propagated) until spark/common/pii_policy.py classifies it
The generator notices orders.coupon_code within ~200 ops and starts filling it.
"""
from __future__ import annotations

import os

import psycopg2


def main() -> None:
    conn = psycopg2.connect(host=os.environ.get("POSTGRES_HOST", "postgres"), dbname=os.environ["POSTGRES_DB"],
                            user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"])
    with conn, conn.cursor() as cur:
        cur.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS coupon_code TEXT")
        cur.execute("ALTER TABLE customers ADD COLUMN IF NOT EXISTS birth_year INTEGER")
        cur.execute("UPDATE customers SET birth_year = 1990 + (customer_id % 20), updated_at = now() "
                    "WHERE customer_id IN (SELECT customer_id FROM customers ORDER BY customer_id DESC LIMIT 20)")
    print("added orders.coupon_code and customers.birth_year; run Silver and inspect its log:")
    print("  expect 'adding column coupon_code' for orders and 'QUARANTINED ... birth_year' for customers")


if __name__ == "__main__":
    main()
