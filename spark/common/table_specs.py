"""Declared source schemas per CDC table (as they arrive in Debezium JSON)."""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class TableSpec:
    name: str
    pk: tuple[str, ...]
    columns: tuple[tuple[str, str], ...]  # (column, spark SQL type) in source form
    # Tables holding PII/sensitive data: new upstream columns are quarantined, not auto-propagated.
    pii_restricted: bool = False

    @property
    def column_names(self) -> list[str]:
        return [c for c, _ in self.columns]


TABLE_SPECS: dict[str, TableSpec] = {
    "customers": TableSpec(
        "customers", ("customer_id",),
        (("customer_id", "bigint"), ("email", "string"), ("phone", "string"), ("full_name", "string"),
         ("street_address", "string"), ("city", "string"), ("region", "string"),
         ("created_at", "timestamp"), ("updated_at", "timestamp")),
        pii_restricted=True,
    ),
    "products": TableSpec(
        "products", ("product_id",),
        (("product_id", "bigint"), ("sku", "string"), ("name", "string"), ("category", "string"),
         ("price", "decimal(12,2)"), ("is_active", "boolean"),
         ("created_at", "timestamp"), ("updated_at", "timestamp")),
    ),
    "orders": TableSpec(
        "orders", ("order_id",),
        (("order_id", "bigint"), ("customer_id", "bigint"), ("status", "string"),
         ("total_amount", "decimal(12,2)"), ("currency", "string"),
         ("created_at", "timestamp"), ("updated_at", "timestamp")),
    ),
    "order_items": TableSpec(
        "order_items", ("order_item_id",),
        (("order_item_id", "bigint"), ("order_id", "bigint"), ("product_id", "bigint"),
         ("quantity", "int"), ("unit_price", "decimal(12,2)")),
    ),
    "payments": TableSpec(
        "payments", ("payment_id",),
        (("payment_id", "bigint"), ("order_id", "bigint"), ("status", "string"), ("amount", "decimal(12,2)"),
         ("payment_token", "string"), ("card_brand", "string"), ("card_last4", "string"),
         ("created_at", "timestamp"), ("updated_at", "timestamp")),
        pii_restricted=True,
    ),
}

# Bookkeeping columns every Silver table carries.
META_COLUMNS: tuple[tuple[str, str], ...] = (
    ("_lsn", "bigint"),
    ("_source_ts_ms", "bigint"),
    ("_op", "string"),
    ("_is_deleted", "boolean"),
    ("_event_id", "string"),
    ("_applied_at", "timestamp"),
)
