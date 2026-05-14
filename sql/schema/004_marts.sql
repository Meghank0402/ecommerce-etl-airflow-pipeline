-- ============================================================================
-- 004_marts.sql  —  Analytical materialized views (data marts)
-- Refreshed at the end of each daily ETL run.
-- ============================================================================

-- ---------------------------------------------------------------------------
-- mart_daily_revenue  —  one row per day
-- ---------------------------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS mart_daily_revenue AS
SELECT
    d.full_date                             AS report_date,
    d.year,
    d.month,
    d.quarter,
    d.day_name,
    d.is_weekend,
    COUNT(DISTINCT o.order_id)              AS total_orders,
    COUNT(DISTINCT o.customer_key)          AS unique_customers,
    SUM(o.gross_amount)::NUMERIC(14, 2)     AS gross_revenue,
    SUM(o.discount_amount)::NUMERIC(14, 2)  AS total_discounts,
    SUM(o.tax_amount)::NUMERIC(14, 2)       AS total_tax,
    SUM(o.net_amount)::NUMERIC(14, 2)       AS net_revenue,
    AVG(o.net_amount)::NUMERIC(10, 2)       AS avg_order_value,
    COUNT(DISTINCT o.order_id)
        FILTER (WHERE o.status = 'cancelled') AS cancelled_orders,
    COUNT(DISTINCT o.order_id)
        FILTER (WHERE o.status = 'returned')  AS returned_orders
FROM fact_orders o
JOIN dim_date    d ON o.date_key = d.date_key
GROUP BY
    d.full_date, d.year, d.month, d.quarter, d.day_name, d.is_weekend
ORDER BY d.full_date;

CREATE UNIQUE INDEX IF NOT EXISTS uq_mart_daily_revenue_date
    ON mart_daily_revenue (report_date);

-- ---------------------------------------------------------------------------
-- mart_customer_ltv  —  lifetime value per customer (current records only)
-- ---------------------------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS mart_customer_ltv AS
SELECT
    c.customer_id,
    c.first_name,
    c.last_name,
    c.email,
    c.segment,
    c.country,
    c.city,
    c.signup_date,
    COUNT(DISTINCT o.order_id)          AS total_orders,
    SUM(o.net_amount)::NUMERIC(14, 2)   AS lifetime_value,
    AVG(o.net_amount)::NUMERIC(10, 2)   AS avg_order_value,
    MIN(d.full_date)                     AS first_order_date,
    MAX(d.full_date)                     AS last_order_date,
    MAX(d.full_date) - MIN(d.full_date)  AS customer_tenure_days,
    COUNT(DISTINCT o.order_id)
        FILTER (WHERE o.status IN ('delivered', 'shipped'))
                                         AS completed_orders
FROM dim_customer c
LEFT JOIN fact_orders o ON c.customer_key = o.customer_key
LEFT JOIN dim_date    d ON o.date_key = d.date_key
WHERE c.is_current = TRUE
GROUP BY
    c.customer_id, c.first_name, c.last_name, c.email,
    c.segment, c.country, c.city, c.signup_date
ORDER BY lifetime_value DESC NULLS LAST;

CREATE UNIQUE INDEX IF NOT EXISTS uq_mart_customer_ltv_id
    ON mart_customer_ltv (customer_id);

-- ---------------------------------------------------------------------------
-- mart_top_products  —  revenue and quantity per product
-- ---------------------------------------------------------------------------
CREATE MATERIALIZED VIEW IF NOT EXISTS mart_top_products AS
SELECT
    p.product_id,
    p.product_name,
    p.category,
    p.sub_category,
    p.brand,
    p.unit_price,
    p.margin_pct,
    COUNT(DISTINCT oi.order_id)              AS order_count,
    SUM(oi.quantity)                         AS units_sold,
    SUM(oi.line_revenue)::NUMERIC(14, 2)     AS total_revenue,
    AVG(oi.unit_price)::NUMERIC(10, 2)       AS avg_selling_price,
    AVG(oi.line_discount)::NUMERIC(10, 2)    AS avg_discount
FROM dim_product    p
JOIN fact_order_items oi ON p.product_key = oi.product_key
GROUP BY
    p.product_id, p.product_name, p.category, p.sub_category,
    p.brand, p.unit_price, p.margin_pct
ORDER BY total_revenue DESC;

CREATE UNIQUE INDEX IF NOT EXISTS uq_mart_top_products_id
    ON mart_top_products (product_id);
