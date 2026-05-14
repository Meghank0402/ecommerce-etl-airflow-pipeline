-- ============================================================================
-- 002_dimensions.sql  —  Dimension tables (Kimball star schema)
-- ============================================================================

CREATE SCHEMA IF NOT EXISTS public;

-- ---------------------------------------------------------------------------
-- dim_date  (pre-populated by bootstrap; never updated via ETL)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_date (
    date_key     INTEGER     PRIMARY KEY,   -- YYYYMMDD
    full_date    DATE        NOT NULL UNIQUE,
    day          SMALLINT    NOT NULL,
    month        SMALLINT    NOT NULL,
    month_name   VARCHAR(10) NOT NULL,
    quarter      SMALLINT    NOT NULL,
    year         SMALLINT    NOT NULL,
    day_of_week  SMALLINT    NOT NULL,      -- 1=Mon … 7=Sun (ISO)
    day_name     VARCHAR(10) NOT NULL,
    week_of_year SMALLINT    NOT NULL,
    is_weekend   BOOLEAN     NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_dim_date_full_date ON dim_date (full_date);
CREATE INDEX IF NOT EXISTS idx_dim_date_year_month ON dim_date (year, month);

-- ---------------------------------------------------------------------------
-- dim_customer  (SCD Type 2 — tracks segment / address changes over time)
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_key    BIGSERIAL   PRIMARY KEY,
    customer_id     TEXT        NOT NULL,   -- natural key
    first_name      TEXT        NOT NULL,
    last_name       TEXT        NOT NULL,
    email           TEXT,
    phone           TEXT,
    country         TEXT,
    city            TEXT,
    segment         TEXT        NOT NULL,   -- Standard | Premium | VIP
    signup_date     DATE        NOT NULL,
    is_active       BOOLEAN     NOT NULL DEFAULT TRUE,
    -- SCD Type 2 columns
    effective_from  DATE        NOT NULL DEFAULT CURRENT_DATE,
    effective_to    DATE,                   -- NULL = current record
    is_current      BOOLEAN     NOT NULL DEFAULT TRUE,
    _inserted_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_dim_customer_current
    ON dim_customer (customer_id) WHERE is_current = TRUE;

CREATE INDEX IF NOT EXISTS idx_dim_customer_id ON dim_customer (customer_id);
CREATE INDEX IF NOT EXISTS idx_dim_customer_segment ON dim_customer (segment);

-- ---------------------------------------------------------------------------
-- dim_product
-- ---------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS dim_product (
    product_key     BIGSERIAL   PRIMARY KEY,
    product_id      TEXT        NOT NULL UNIQUE,  -- natural key
    product_name    TEXT        NOT NULL,
    category        TEXT        NOT NULL,
    sub_category    TEXT        NOT NULL,
    brand           TEXT        NOT NULL,
    unit_price      NUMERIC(10, 2) NOT NULL,
    cost            NUMERIC(10, 2) NOT NULL,
    margin_pct      NUMERIC(6, 4),
    is_active       BOOLEAN     NOT NULL DEFAULT TRUE,
    _inserted_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    _updated_at     TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_dim_product_category ON dim_product (category);
CREATE INDEX IF NOT EXISTS idx_dim_product_active ON dim_product (is_active);
