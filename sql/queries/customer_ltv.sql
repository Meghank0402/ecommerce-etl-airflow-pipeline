-- Customer lifetime value by segment
SELECT
    segment,
    COUNT(customer_id)               AS customer_count,
    ROUND(AVG(lifetime_value), 2)    AS avg_ltv,
    ROUND(MAX(lifetime_value), 2)    AS max_ltv,
    ROUND(AVG(total_orders), 1)      AS avg_orders,
    ROUND(AVG(avg_order_value), 2)   AS avg_order_value,
    ROUND(AVG(customer_tenure_days)) AS avg_tenure_days
FROM mart_customer_ltv
GROUP BY segment
ORDER BY avg_ltv DESC;
