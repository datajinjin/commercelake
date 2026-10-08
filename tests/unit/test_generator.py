import random
from decimal import Decimal

from generator import synthetic
from generator.config import GeneratorConfig
from generator.workload import Workload


class FakeCursor:
    def __init__(self, rows=None, rowcount=1):
        self.sql: list[tuple[str, tuple]] = []
        self._rows = rows or []
        self.rowcount = rowcount

    def execute(self, sql, params=()):
        self.sql.append((sql, params))

    def fetchall(self):
        return self._rows

    def fetchone(self):
        return self._rows[0] if self._rows else None


def wl(**kw):
    return Workload(conn=None, cfg=GeneratorConfig(dsn="x", seed=1, **kw), rng=random.Random(1))


def test_actions_cover_insert_update_delete():
    names = wl()._names
    assert {"create_order", "pay_order", "cancel_order", "delete_cancelled_order", "delete_inactive_customer"} <= set(names)
    assert "invalid_transition" not in names
    assert "invalid_transition" in wl(invalid_transition_prob=0.5)._names


def test_pay_order_writes_payment_in_same_transaction_by_default():
    cur = FakeCursor(rows=[(10, Decimal("100.00"))])
    w = wl(payment_delay_prob=0.0, failed_payment_prob=0.0)
    w.pay_order(cur)
    stmts = [s for s, _ in cur.sql]
    assert any("SET status = 'PAID'" in s for s in stmts)
    assert any(s.startswith("INSERT INTO payments") for s in stmts)


def test_delayed_payment_is_deferred_not_lost():
    cur = FakeCursor(rows=[(10, Decimal("100.00"))])
    w = wl(payment_delay_prob=1.0, failed_payment_prob=0.0)
    w.pay_order(cur)
    assert not any(s.startswith("INSERT INTO payments") for s, _ in cur.sql)
    assert w._deferred and w._deferred[0][2] == "insert_payment"


def test_missing_payment_fault():
    cur = FakeCursor(rows=[(10, Decimal("100.00"))])
    w = wl(missing_payment_prob=1.0, payment_delay_prob=0.0, failed_payment_prob=0.0)
    w.pay_order(cur)
    assert not any(s.startswith("INSERT INTO payments") for s, _ in cur.sql) and not w._deferred


def test_late_payment_for_cancelled_order_schedules_refund():
    cur = FakeCursor(rows=[("CANCELLED",)])
    w = wl()
    w._run_deferred(cur, "insert_payment", (10, Decimal("1.00")))
    assert w._deferred[0][2] == "refund"


def test_product_prices_are_money():
    p = synthetic.product(random.Random(3), 1)
    assert p["price"] == p["price"].quantize(Decimal("0.01")) and p["price"] > 0
