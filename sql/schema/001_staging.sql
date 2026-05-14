-- ============================================================================
-- 001_staging.sql  —  Staging layer
-- Raw data lands here before transformation. Tables are truncated on each run.
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS staging;

-- ---------------------------------------------------------------------------
-- Customers staging
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.stg_customers (
    customer_id   TEXT        NOT NULL,
    first_name    TEXT,
    last_name     TEXT,
    email         TEXT,
    phone         TEXT,
    country       TEXT,
    city          TEXT,
    segment       TEXT,
    signup_date   DATE,
    is_active     BOOLEAN,
    _loaded_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ---------------------------------------------------------------------------
-- Products staging
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.stg_products (
    product_id    TEXT            NOT NULL,
    product_name  TEXT,
    category      TEXT,
    sub_category  TEXT,
    brand         TEXT,
    unit_price    NUMERIC(10, 2),
    cost          NUMERIC(10, 2),
    margin_pct    NUMERIC(6, 4),
    is_active     BOOLEAN,
    _loaded_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ---------------------------------------------------------------------------
-- Orders staging
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.stg_orders (
    order_id        TEXT            NOT NULL,
    customer_id     TEXT,
    order_date      DATE,
    date_key        INTEGER,
    status          TEXT,
    payment_method  TEXT,
    gross_amount    NUMERIC(12, 2),
    discount_amount NUMERIC(12, 2),
    tax_amount      NUMERIC(12, 2),
    net_amount      NUMERIC(12, 2),
    currency        CHAR(3),
    _loaded_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ---------------------------------------------------------------------------
-- Order items staging
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS staging.stg_order_items (
    order_item_id TEXT            NOT NULL,
    order_id      TEXT,
    product_id    TEXT,
    date_key      INTEGER,
    quantity      INTEGER,
    unit_price    NUMERIC(10, 2),
    line_discount NUMERIC(10, 2),
    line_revenue  NUMERIC(12, 2),
    _loaded_at    TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
