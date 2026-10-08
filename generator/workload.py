"""Continuous OLTP workload generator for CommerceLake.

Produces realistic INSERT / UPDATE / DELETE traffic against PostgreSQL so Debezium has a
real WAL stream to capture. Order lifecycle:

    CREATED -> PAID -> SHIPPED -> COMPLETED
    CREATED -> CANCELLED
    CREATED -> PAID -> CANCELLED (payment refunded)

Cross-table timing is deliberately realistic: most payments are written in the same
transaction as the PAID update, but a configurable share is written seconds later in a
separate transaction. Fault injection (missing payment, amount mismatch, invalid state
transition) is off by default and enabled via env vars (see .env.example).
"""
from __future__ import annotations

import argparse
import heapq
import itertools
import logging
import random
import time
from decimal import Decimal

from generator import synthetic
from generator.config import GeneratorConfig

log = logging.getLogger("generator")

BASE_ACTIONS: list[tuple[str, int]] = [
    ("create_order", 30),
    ("pay_order", 20),
    ("ship_order", 12),
    ("complete_order", 10),
    ("cancel_order", 5),
    ("create_customer", 6),
    ("update_customer", 5),
    ("update_product", 5),
    ("create_product", 2),
    ("delete_cancelled_order", 3),
    ("delete_inactive_customer", 1),
]


class Workload:
    def __init__(self, conn, cfg: GeneratorConfig, rng: random.Random | None = None):
        self.conn = conn
        self.cfg = cfg
        self.rng = rng or random.Random(cfg.seed)
        self._deferred: list[tuple[float, int, str, tuple]] = []
        self._seq = itertools.count()
        self.ops = 0
        self.has_coupon_column = False
        actions = list(BASE_ACTIONS)
        if cfg.invalid_transition_prob > 0:
            actions.append(("invalid_transition", 1))
        self._names = [a for a, _ in actions]
        self._weights = [w for _, w in actions]

    # ------------------------------------------------------------------ helpers
    def _pick(self, cur, sql: str, params: tuple = ()):
        cur.execute(sql, params)
        rows = cur.fetchall()
        return self.rng.choice(rows) if rows else None

    def _defer(self, delay_sec: float, kind: str, payload: tuple) -> None:
        heapq.heappush(self._deferred, (time.monotonic() + delay_sec, next(self._seq), kind, payload))

    def _refresh_schema_flags(self, cur) -> None:
        cur.execute(
            "SELECT 1 FROM information_schema.columns "
            "WHERE table_name = 'orders' AND column_name = 'coupon_code'"
        )
        found = cur.fetchone() is not None
        if found and not self.has_coupon_column:
            log.info("schema change detected: orders.coupon_code now populated by generator")
        self.has_coupon_column = found

    # ------------------------------------------------------------------ seeding
    def seed(self) -> None:
        with self.conn, self.conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM customers")
            missing = self.cfg.seed_customers - cur.fetchone()[0]
            for _ in range(max(0, missing)):
                self._insert_customer(cur)
            cur.execute("SELECT count(*) FROM products")
            n_products = cur.fetchone()[0]
            for i in range(max(0, self.cfg.seed_products - n_products)):
                self._insert_product(cur, n_products + i)
        log.info("seed complete")

    def _insert_customer(self, cur) -> None:
        city, region = synthetic.city_region(self.rng)
        cur.execute(
            "INSERT INTO customers (email, phone, full_name, street_address, city, region) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (synthetic.email(self.rng), synthetic.phone(self.rng), synthetic.full_name(self.rng),
             synthetic.street_address(self.rng), city, region),
        )

    def _insert_product(self, cur, n: int) -> None:
        p = synthetic.product(self.rng, n)
        cur.execute(
            "INSERT INTO products (sku, name, category, price) VALUES (%s, %s, %s, %s)",
            (p["sku"], p["name"], p["category"], p["price"]),
        )

    def _choose_product(self, cur):
        if self.rng.random() < self.cfg.hot_product_ratio:
            cur.execute("SELECT product_id, price FROM products WHERE is_active ORDER BY product_id LIMIT 1")
            return cur.fetchone()
        return self._pick(cur, "SELECT product_id, price FROM products WHERE is_active ORDER BY random() LIMIT 20")

    def _insert_payment(self, cur, order_id: int, amount: Decimal, status: str) -> None:
        cur.execute(
            "INSERT INTO payments (order_id, status, amount, payment_token, card_brand, card_last4) "
            "VALUES (%s, %s, %s, %s, %s, %s)",
            (order_id, status, amount, synthetic.payment_token(self.rng),
             synthetic.card_brand(self.rng), synthetic.card_last4(self.rng)),
        )

    # ------------------------------------------------------------------ actions
    def create_customer(self, cur) -> None:
        self._insert_customer(cur)

    def update_customer(self, cur) -> None:
        row = self._pick(cur, "SELECT customer_id FROM customers ORDER BY customer_id DESC LIMIT 300")
        if row:
            city, region = synthetic.city_region(self.rng)
            cur.execute(
                "UPDATE customers SET phone = %s, city = %s, region = %s, updated_at = now() "
                "WHERE customer_id = %s",
                (synthetic.phone(self.rng), city, region, row[0]),
            )

    def create_product(self, cur) -> None:
        cur.execute("SELECT coalesce(max(product_id), 0) FROM products")
        self._insert_product(cur, cur.fetchone()[0] + 1)

    def update_product(self, cur) -> None:
        row = self._pick(cur, "SELECT product_id FROM products ORDER BY random() LIMIT 20")
        if not row:
            return
        if self.rng.random() < 0.1:
            cur.execute("UPDATE products SET is_active = NOT is_active, updated_at = now() WHERE product_id = %s",
                        (row[0],))
        else:
            factor = Decimal(str(round(self.rng.uniform(0.85, 1.15), 2)))
            cur.execute("UPDATE products SET price = round(price * %s, 2), updated_at = now() "
                        "WHERE product_id = %s", (factor, row[0]))

    def create_order(self, cur) -> None:
        customer = self._pick(cur, "SELECT customer_id FROM customers ORDER BY customer_id DESC LIMIT 500")
        if not customer:
            return
        lines = []
        for _ in range(self.rng.randint(1, 4)):
            prod = self._choose_product(cur)
            if prod:
                lines.append((prod[0], self.rng.randint(1, 3), Decimal(prod[1])))
        if not lines:
            return
        total = synthetic.money(sum((q * p for _, q, p in lines), Decimal("0")))
        backdate_sec = self.rng.uniform(0, self.cfg.backdate_days * 86400)
        cols = "customer_id, status, total_amount, currency, created_at, updated_at"
        vals = "%s, 'CREATED', %s, 'KRW', now() - make_interval(secs => %s), now()"
        params: list = [customer[0], total, backdate_sec]
        if self.has_coupon_column and self.rng.random() < 0.3:
            cols += ", coupon_code"
            vals += ", %s"
            params.append(f"CPN{self.rng.randint(1, 20):02d}")
        cur.execute(f"INSERT INTO orders ({cols}) VALUES ({vals}) RETURNING order_id", tuple(params))
        order_id = cur.fetchone()[0]
        for product_id, qty, price in lines:
            cur.execute(
                "INSERT INTO order_items (order_id, product_id, quantity, unit_price) VALUES (%s, %s, %s, %s)",
                (order_id, product_id, qty, price),
            )

    def pay_order(self, cur) -> None:
        row = self._pick(cur, "SELECT order_id, total_amount FROM orders WHERE status = 'CREATED' "
                              "ORDER BY order_id DESC LIMIT 200")
        if not row:
            return
        order_id, total = row[0], Decimal(row[1])
        if self.rng.random() < self.cfg.failed_payment_prob:
            self._insert_payment(cur, order_id, total, "FAILED")  # order stays CREATED
            return
        cur.execute("UPDATE orders SET status = 'PAID', updated_at = now() "
                    "WHERE order_id = %s AND status = 'CREATED'", (order_id,))
        if cur.rowcount == 0:
            return
        amount = total
        if self.rng.random() < self.cfg.amount_mismatch_prob:
            amount = total + Decimal("1000.00")
            log.warning("FAULT amount_mismatch order_id=%s", order_id)
        if self.rng.random() < self.cfg.missing_payment_prob:
            log.warning("FAULT missing_payment order_id=%s (payment never written)", order_id)
            return
        if self.rng.random() < self.cfg.payment_delay_prob:
            delay = self.rng.uniform(1.0, self.cfg.payment_delay_max_sec)
            self._defer(delay, "insert_payment", (order_id, amount))
            return
        self._insert_payment(cur, order_id, amount, "SUCCEEDED")

    def _advance(self, cur, src: str, dst: str) -> None:
        row = self._pick(cur, "SELECT order_id FROM orders WHERE status = %s ORDER BY order_id DESC LIMIT 200",
                         (src,))
        if row:
            cur.execute("UPDATE orders SET status = %s, updated_at = now() WHERE order_id = %s AND status = %s",
                        (dst, row[0], src))

    def ship_order(self, cur) -> None:
        self._advance(cur, "PAID", "SHIPPED")

    def complete_order(self, cur) -> None:
        self._advance(cur, "SHIPPED", "COMPLETED")

    def cancel_order(self, cur) -> None:
        row = self._pick(cur, "SELECT order_id FROM orders WHERE status IN ('CREATED', 'PAID') "
                              "ORDER BY order_id DESC LIMIT 200")
        if not row:
            return
        cur.execute("UPDATE orders SET status = 'CANCELLED', updated_at = now() "
                    "WHERE order_id = %s AND status IN ('CREATED', 'PAID')", (row[0],))
        cur.execute("UPDATE payments SET status = 'REFUNDED', updated_at = now() "
                    "WHERE order_id = %s AND status = 'SUCCEEDED'", (row[0],))

    def delete_cancelled_order(self, cur) -> None:
        row = self._pick(cur, "SELECT order_id FROM orders WHERE status = 'CANCELLED' ORDER BY order_id LIMIT 50")
        if row:  # ON DELETE CASCADE also emits DELETE events for order_items/payments
            cur.execute("DELETE FROM orders WHERE order_id = %s", (row[0],))

    def delete_inactive_customer(self, cur) -> None:
        cur.execute(
            "DELETE FROM customers WHERE customer_id = ("
            "  SELECT c.customer_id FROM customers c"
            "  WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id)"
            "  ORDER BY c.customer_id DESC LIMIT 1)"
        )

    def invalid_transition(self, cur) -> None:
        if self.rng.random() >= self.cfg.invalid_transition_prob:
            return
        row = self._pick(cur, "SELECT order_id FROM orders WHERE status = 'COMPLETED' ORDER BY order_id DESC LIMIT 50")
        if row:
            log.warning("FAULT invalid_transition COMPLETED->PAID order_id=%s", row[0])
            cur.execute("UPDATE orders SET status = 'PAID', updated_at = now() WHERE order_id = %s", (row[0],))

    # ------------------------------------------------------------------ deferred work
    def _run_deferred(self, cur, kind: str, payload: tuple) -> None:
        if kind == "insert_payment":
            order_id, amount = payload
            cur.execute("SELECT status FROM orders WHERE order_id = %s", (order_id,))
            row = cur.fetchone()
            if row is None:
                return  # order deleted meanwhile
            self._insert_payment(cur, order_id, amount, "SUCCEEDED")
            if row[0] == "CANCELLED":
                # Late payment for an already cancelled order -> refund a bit later.
                self._defer(self.rng.uniform(1.0, 5.0), "refund", (order_id,))
        elif kind == "refund":
            cur.execute("UPDATE payments SET status = 'REFUNDED', updated_at = now() "
                        "WHERE order_id = %s AND status = 'SUCCEEDED'", payload)

    def step(self) -> None:
        now = time.monotonic()
        while self._deferred and self._deferred[0][0] <= now:
            _, _, kind, payload = heapq.heappop(self._deferred)
            with self.conn, self.conn.cursor() as cur:
                self._run_deferred(cur, kind, payload)
        action = self.rng.choices(self._names, weights=self._weights, k=1)[0]
        with self.conn, self.conn.cursor() as cur:
            if self.ops % 200 == 0:
                self._refresh_schema_flags(cur)
            getattr(self, action)(cur)
        self.ops += 1

    def run(self, duration_sec: float | None = None, max_ops: int | None = None) -> None:
        start = time.monotonic()
        interval = 1.0 / self.cfg.rate_per_sec if self.cfg.rate_per_sec > 0 else 0.0
        while True:
            if duration_sec is not None and time.monotonic() - start >= duration_sec:
                break
            if max_ops is not None and self.ops >= max_ops:
                break
            self.step()
            if self.ops % 1000 == 0:
                log.info("ops=%d deferred=%d", self.ops, len(self._deferred))
            if interval:
                time.sleep(interval)


def connect_with_retry(dsn: str, attempts: int = 30, wait: float = 2.0):
    import psycopg2  # imported lazily so unit tests do not need a DB driver

    last: Exception | None = None
    for _ in range(attempts):
        try:
            return psycopg2.connect(dsn)
        except psycopg2.OperationalError as exc:  # pragma: no cover - needs DB
            last = exc
            time.sleep(wait)
    raise RuntimeError(f"could not connect to PostgreSQL: {last}")


def main() -> None:
    parser = argparse.ArgumentParser(description="CommerceLake OLTP workload generator")
    parser.add_argument("--duration", type=float, default=None, help="seconds to run (default: forever)")
    parser.add_argument("--max-ops", type=int, default=None)
    parser.add_argument("--rate", type=float, default=None, help="override GENERATOR_RATE ops/sec")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    cfg = GeneratorConfig.from_env()
    if args.rate is not None:
        cfg = GeneratorConfig(**{**cfg.__dict__, "rate_per_sec": args.rate})
    conn = connect_with_retry(cfg.dsn)
    wl = Workload(conn, cfg)
    wl.seed()
    wl.run(duration_sec=args.duration, max_ops=args.max_ops)


if __name__ == "__main__":
    main()
