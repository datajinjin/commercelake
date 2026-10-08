-- CommerceLake OLTP schema (source of truth for CDC).
-- PII columns: customers.email, customers.phone, customers.full_name, customers.street_address.
-- Payments never contain PAN/CVV: only a PSP-style token, brand and last4.

CREATE TABLE customers (
    customer_id     BIGSERIAL PRIMARY KEY,
    email           TEXT NOT NULL UNIQUE,
    phone           TEXT,
    full_name       TEXT,
    street_address  TEXT,
    city            TEXT NOT NULL,
    region          TEXT NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE products (
    product_id  BIGSERIAL PRIMARY KEY,
    sku         TEXT NOT NULL UNIQUE,
    name        TEXT NOT NULL,
    category    TEXT NOT NULL,
    price       NUMERIC(12, 2) NOT NULL CHECK (price >= 0),
    is_active   BOOLEAN NOT NULL DEFAULT TRUE,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE orders (
    order_id      BIGSERIAL PRIMARY KEY,
    customer_id   BIGINT NOT NULL REFERENCES customers (customer_id),
    status        TEXT NOT NULL CHECK (status IN ('CREATED', 'PAID', 'SHIPPED', 'COMPLETED', 'CANCELLED')),
    total_amount  NUMERIC(12, 2) NOT NULL CHECK (total_amount >= 0),
    currency      CHAR(3) NOT NULL DEFAULT 'KRW',
    created_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX orders_status_idx ON orders (status, order_id);
CREATE INDEX orders_customer_idx ON orders (customer_id);

CREATE TABLE order_items (
    order_item_id  BIGSERIAL PRIMARY KEY,
    order_id       BIGINT NOT NULL REFERENCES orders (order_id) ON DELETE CASCADE,
    product_id     BIGINT NOT NULL REFERENCES products (product_id),
    quantity       INTEGER NOT NULL CHECK (quantity > 0),
    unit_price     NUMERIC(12, 2) NOT NULL CHECK (unit_price >= 0)
);
CREATE INDEX order_items_order_idx ON order_items (order_id);

CREATE TABLE payments (
    payment_id     BIGSERIAL PRIMARY KEY,
    order_id       BIGINT NOT NULL REFERENCES orders (order_id) ON DELETE CASCADE,
    status         TEXT NOT NULL CHECK (status IN ('SUCCEEDED', 'FAILED', 'REFUNDED')),
    amount         NUMERIC(12, 2) NOT NULL CHECK (amount >= 0),
    payment_token  TEXT NOT NULL,
    card_brand     TEXT NOT NULL,
    card_last4     CHAR(4) NOT NULL CHECK (card_last4 ~ '^[0-9]{4}$'),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX payments_order_idx ON payments (order_id);

-- Full before-images for UPDATE/DELETE events (needed for transition checks and tombstones).
ALTER TABLE customers   REPLICA IDENTITY FULL;
ALTER TABLE products    REPLICA IDENTITY FULL;
ALTER TABLE orders      REPLICA IDENTITY FULL;
ALTER TABLE order_items REPLICA IDENTITY FULL;
ALTER TABLE payments    REPLICA IDENTITY FULL;

-- Publication created by the table owner; Debezium uses it with publication.autocreate.mode=disabled
-- so the CDC user needs no ownership privileges.
CREATE PUBLICATION commercelake_pub FOR TABLE customers, products, orders, order_items, payments;
