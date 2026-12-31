-- LedgerFlow source schema (database: shop) + pipeline metrics db (ops).
-- Runs once, via docker-entrypoint-initdb.d, against POSTGRES_DB (= shop).
--
-- Conventions:
--   money  -> NUMERIC(12,2)
--   time   -> TIMESTAMPTZ, default now()
--   every business table has created_at + updated_at (updated_at via trigger)
--   the five business tables get REPLICA IDENTITY FULL so Debezium emits a
--     complete `before` image on UPDATE/DELETE.

-- ---------------------------------------------------------------------------
-- updated_at trigger function
-- ---------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = now();
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- ---------------------------------------------------------------------------
-- customers
-- ---------------------------------------------------------------------------
CREATE TABLE customers (
    customer_id  BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    email        TEXT        NOT NULL UNIQUE,
    country      TEXT        NOT NULL,
    status       TEXT        NOT NULL DEFAULT 'active'
                 CHECK (status IN ('active', 'inactive', 'blocked')),
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- products
-- ---------------------------------------------------------------------------
CREATE TABLE products (
    product_id   BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    name         TEXT          NOT NULL,
    category     TEXT          NOT NULL,
    price        NUMERIC(12,2) NOT NULL CHECK (price >= 0),
    created_at   TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at   TIMESTAMPTZ   NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- orders
--   total_amount is kept equal to the sum of its order_items by the generator.
--   customer_id RESTRICT: a customer with orders cannot be deleted.
-- ---------------------------------------------------------------------------
CREATE TABLE orders (
    order_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_id   BIGINT        NOT NULL REFERENCES customers(customer_id) ON DELETE RESTRICT,
    status        TEXT          NOT NULL DEFAULT 'pending'
                  CHECK (status IN ('pending', 'confirmed', 'shipped', 'delivered', 'cancelled')),
    total_amount  NUMERIC(12,2) NOT NULL DEFAULT 0 CHECK (total_amount >= 0),
    currency      TEXT          NOT NULL DEFAULT 'USD'
                  CHECK (currency IN ('USD', 'EUR', 'GBP')),
    created_at    TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX idx_orders_customer_id ON orders(customer_id);

-- ---------------------------------------------------------------------------
-- order_items
--   order_id CASCADE: deleting an order removes its items.
--   product_id RESTRICT: a product referenced by an item cannot be deleted.
-- ---------------------------------------------------------------------------
CREATE TABLE order_items (
    order_item_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id      BIGINT        NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    product_id    BIGINT        NOT NULL REFERENCES products(product_id) ON DELETE RESTRICT,
    quantity      INTEGER       NOT NULL CHECK (quantity > 0),
    unit_price    NUMERIC(12,2) NOT NULL CHECK (unit_price >= 0),
    created_at    TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at    TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX idx_order_items_order_id ON order_items(order_id);
CREATE INDEX idx_order_items_product_id ON order_items(product_id);

-- ---------------------------------------------------------------------------
-- payments
--   order_id CASCADE: deleting an order removes its payments.
-- ---------------------------------------------------------------------------
CREATE TABLE payments (
    payment_id      BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    order_id        BIGINT        NOT NULL REFERENCES orders(order_id) ON DELETE CASCADE,
    amount          NUMERIC(12,2) NOT NULL CHECK (amount >= 0),
    payment_status  TEXT          NOT NULL DEFAULT 'pending'
                    CHECK (payment_status IN ('pending', 'succeeded', 'failed', 'refunded')),
    processed_at    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ   NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ   NOT NULL DEFAULT now()
);
CREATE INDEX idx_payments_order_id ON payments(order_id);

-- ---------------------------------------------------------------------------
-- debezium_heartbeat
--   A tiny table the connector updates on a timer (Phase 2) so the replication
--   slot keeps advancing even when business tables are idle. No updated_at
--   trigger and no REPLICA IDENTITY FULL: it is infrastructure, not business
--   data, and its events are ignored by the consumer.
-- ---------------------------------------------------------------------------
CREATE TABLE debezium_heartbeat (
    id       INTEGER     PRIMARY KEY DEFAULT 1 CHECK (id = 1),
    beat_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
INSERT INTO debezium_heartbeat (id, beat_at) VALUES (1, now());

-- ---------------------------------------------------------------------------
-- updated_at triggers on the five business tables
-- ---------------------------------------------------------------------------
CREATE TRIGGER trg_customers_updated_at
    BEFORE UPDATE ON customers
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_products_updated_at
    BEFORE UPDATE ON products
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_orders_updated_at
    BEFORE UPDATE ON orders
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_order_items_updated_at
    BEFORE UPDATE ON order_items
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();
CREATE TRIGGER trg_payments_updated_at
    BEFORE UPDATE ON payments
    FOR EACH ROW EXECUTE FUNCTION set_updated_at();

-- ---------------------------------------------------------------------------
-- REPLICA IDENTITY FULL on the five business tables (roadmap #2)
-- ---------------------------------------------------------------------------
ALTER TABLE customers   REPLICA IDENTITY FULL;
ALTER TABLE products    REPLICA IDENTITY FULL;
ALTER TABLE orders      REPLICA IDENTITY FULL;
ALTER TABLE order_items REPLICA IDENTITY FULL;
ALTER TABLE payments    REPLICA IDENTITY FULL;

-- ---------------------------------------------------------------------------
-- ops: a separate database for pipeline metrics (lag, DLQ, batches,
-- reconciliation). Tables are added by the phases that write them (3 and 6);
-- here we create the database and a namespace so they have a home.
-- ---------------------------------------------------------------------------
CREATE DATABASE ops;
\connect ops
CREATE SCHEMA IF NOT EXISTS pipeline;
COMMENT ON SCHEMA pipeline IS 'LedgerFlow pipeline metrics: lag, DLQ, batches, reconciliation (populated in phases 3 and 6).';
