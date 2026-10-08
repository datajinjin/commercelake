"""Reconcile daily revenue: PostgreSQL OLTP (source of truth) vs Gold (via Trino).

Both sides use domain.lifecycle.REVENUE_STATUSES. Because the lake is eventually consistent,
an exact match is only expected once the pipeline has drained:

  1. stop the generator          (docker compose stop generator)
  2. wait until Bronze caught up  (make verify-bronze)
  3. run Silver + Gold
  4. python3 quality/oltp_gold_reconciliation.py   -> expect 0 mismatching days

While traffic is flowing, use --exclude-recent-days N to compare only settled dates.
"""
from __future__ import annotations

import argparse
import datetime as dt
import os
import sys
from decimal import Decimal

from domain.lifecycle import REVENUE_STATUSES

REVENUE_IN = ", ".join(f"'{s}'" for s in sorted(REVENUE_STATUSES))


def compare(oltp: dict, gold: dict, tolerance: Decimal = Decimal("0.00")) -> list[dict]:
    """Pure comparison of {date: (orders, revenue)} maps; returns mismatching days."""
    out = []
    for day in sorted(set(oltp) | set(gold)):
        o, g = oltp.get(day, (0, Decimal("0"))), gold.get(day, (0, Decimal("0")))
        if o[0] != g[0] or abs(Decimal(o[1]) - Decimal(g[1])) > tolerance:
            out.append({"date": str(day), "oltp_orders": o[0], "gold_orders": g[0],
                        "oltp_revenue": str(o[1]), "gold_revenue": str(g[1])})
    return out


def fetch_oltp(cutoff: dt.date | None) -> dict:
    import psycopg2

    conn = psycopg2.connect(host=os.environ.get("POSTGRES_HOST", "postgres"), port=os.environ.get("POSTGRES_PORT", "5432"),
                            dbname=os.environ["POSTGRES_DB"], user=os.environ["POSTGRES_USER"],
                            password=os.environ["POSTGRES_PASSWORD"])
    with conn, conn.cursor() as cur:
        cur.execute(f"""
            SELECT (created_at AT TIME ZONE 'UTC')::date AS d, COUNT(*),
                   COALESCE(SUM(CASE WHEN status IN ({REVENUE_IN}) THEN total_amount END), 0)
            FROM orders GROUP BY 1""")
        rows = cur.fetchall()
    return {r[0]: (r[1], Decimal(r[2])) for r in rows if cutoff is None or r[0] < cutoff}


def fetch_gold(cutoff: dt.date | None) -> dict:
    import trino

    conn = trino.dbapi.connect(host=os.environ.get("TRINO_HOST", "trino"), port=int(os.environ.get("TRINO_PORT", "8080")),
                               user="commercelake-reconciliation", catalog="lakehouse", schema="gold")
    cur = conn.cursor()
    cur.execute("SELECT order_date, orders, gross_revenue FROM daily_sales")
    return {r[0]: (r[1], Decimal(r[2])) for r in cur.fetchall() if cutoff is None or r[0] < cutoff}


def main() -> int:
    p = argparse.ArgumentParser()
    p.add_argument("--exclude-recent-days", type=int, default=0)
    a = p.parse_args()
    cutoff = dt.datetime.now(dt.timezone.utc).date() - dt.timedelta(days=a.exclude_recent_days - 1) \
        if a.exclude_recent_days > 0 else None
    mismatches = compare(fetch_oltp(cutoff), fetch_gold(cutoff))
    if mismatches:
        print(f"MISMATCH on {len(mismatches)} day(s):")
        for m in mismatches[:50]:
            print("  ", m)
        return 1
    print("OLTP and Gold daily revenue match.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
