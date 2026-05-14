-- ============================================================================
-- 003_facts.sql  —  Fact tables
-- ============================================================================

-- ---------------------------------------------------------------------------
-- fact_orders  (order header grain)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_orders (
    order_id        TEXT            PRIMARY KEY,
    customer_key    BIGINT          NOT NULL REFERENCES dim_customer (customer_key),
    date_key        INTEGER         NOT NULL REFERENCES dim_date (date_key),
    status          TEXT            NOT NULL,
    payment_method  TEXT            NOT NULL,
    gross_amount    NUMERIC(12, 2)  NOT NULL,
    discount_amount NUMERIC(12, 2)  NOT NULL DEFAULT 0,
    tax_amount      NUMERIC(12, 2)  NOT NULL DEFAULT 0,
    net_amount      NUMERIC(12, 2)  NOT NULL,
    currency        CHAR(3)         NOT NULL DEFAULT 'USD',
    _inserted_at    TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    _updated_at     TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fact_orders_customer_key ON fact_orders (customer_key);
CREATE INDEX IF NOT EXISTS idx_fact_orders_date_key     ON fact_orders (date_key);
CREATE INDEX IF NOT EXISTS idx_fact_orders_status       ON fact_orders (status);

-- ---------------------------------------------------------------------------
-- fact_order_items  (line-item grain)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS fact_order_items (
    order_item_id TEXT            PRIMARY KEY,
    order_id      TEXT            NOT NULL REFERENCES fact_orders (order_id),
    product_key   BIGINT          NOT NULL REFERENCES dim_product (product_key),
    date_key      INTEGER         NOT NULL REFERENCES dim_date (date_key),
    quantity      INTEGER         NOT NULL,
    unit_price    NUMERIC(10, 2)  NOT NULL,
    line_discount NUMERIC(10, 2)  NOT NULL DEFAULT 0,
    line_revenue  NUMERIC(12, 2)  NOT NULL,
    _inserted_at  TIMESTAMPTZ     NOT NULL DEFAULT NOW(),
    _updated_at   TIMESTAMPTZ     NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_fact_items_order_id   ON fact_order_items (order_id);
CREATE INDEX IF NOT EXISTS idx_fact_items_product_key ON fact_order_items (product_key);
CREATE INDEX IF NOT EXISTS idx_fact_items_date_key    ON fact_order_items (date_key);
