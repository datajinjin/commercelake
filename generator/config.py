from __future__ import annotations

import os
from dataclasses import dataclass


def _f(name: str, default: float) -> float:
    return float(os.environ.get(name, default))


def _i(name: str, default: int) -> int:
    return int(os.environ.get(name, default))


@dataclass(frozen=True)
class GeneratorConfig:
    dsn: str
    rate_per_sec: float = 5.0
    seed: int | None = None
    seed_customers: int = 500
    seed_products: int = 200
    backdate_days: int = 30
    # Fraction of order lines that go to the single "hot" product (skew experiments).
    hot_product_ratio: float = 0.0
    # Cross-table timing: some payments are written in a later transaction than the PAID update.
    payment_delay_prob: float = 0.10
    payment_delay_max_sec: float = 20.0
    # Fault injection (all default 0 = clean workload).
    missing_payment_prob: float = 0.0
    amount_mismatch_prob: float = 0.0
    invalid_transition_prob: float = 0.0
    failed_payment_prob: float = 0.05

    @classmethod
    def from_env(cls) -> GeneratorConfig:
        dsn = os.environ.get("GENERATOR_DSN") or (
            f"host={os.environ.get('POSTGRES_HOST', 'postgres')} "
            f"port={os.environ.get('POSTGRES_PORT', '5432')} "
            f"dbname={os.environ['POSTGRES_DB']} "
            f"user={os.environ['POSTGRES_USER']} "
            f"password={os.environ['POSTGRES_PASSWORD']}"
        )
        seed = os.environ.get("GENERATOR_SEED")
        return cls(
            dsn=dsn,
            rate_per_sec=_f("GENERATOR_RATE", 5.0),
            seed=int(seed) if seed else None,
            seed_customers=_i("GENERATOR_SEED_CUSTOMERS", 500),
            seed_products=_i("GENERATOR_SEED_PRODUCTS", 200),
            backdate_days=_i("GENERATOR_BACKDATE_DAYS", 30),
            hot_product_ratio=_f("GENERATOR_HOT_PRODUCT_RATIO", 0.0),
            payment_delay_prob=_f("GENERATOR_PAYMENT_DELAY_PROB", 0.10),
            payment_delay_max_sec=_f("GENERATOR_PAYMENT_DELAY_MAX_SEC", 20.0),
            missing_payment_prob=_f("FAULT_MISSING_PAYMENT_PROB", 0.0),
            amount_mismatch_prob=_f("FAULT_AMOUNT_MISMATCH_PROB", 0.0),
            invalid_transition_prob=_f("FAULT_INVALID_TRANSITION_PROB", 0.0),
            failed_payment_prob=_f("GENERATOR_FAILED_PAYMENT_PROB", 0.05),
        )
