-- Daily revenue report for the last N days
-- Usage: replace :days with an integer (e.g. 30)

SELECT
    report_date,
    total_orders,
    unique_customers,
    gross_revenue,
    total_discounts,
    net_revenue,
    avg_order_value,
    cancelled_orders,
    returned_orders,
    ROUND(
        100.0 * cancelled_orders / NULLIF(total_orders, 0), 2
    ) AS cancel_rate_pct
FROM mart_daily_revenue
WHERE report_date >= CURRENT_DATE - INTERVAL '30 days'
ORDER BY report_date DESC;
