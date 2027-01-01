-- Run after Gold succeeds. Read-only.
SELECT table_schema, table_name
FROM information_schema.tables
WHERE table_schema IN ('core','analytics','pipeline_control')
ORDER BY table_schema, table_name;

SELECT * FROM pipeline_control.publications
ORDER BY published_at DESC LIMIT 10;

SELECT COUNT(*) AS line_items,
       SUM(line_revenue) AS revenue
FROM core.fact_order_items;

SELECT COUNT(*) AS orders,
       SUM(order_revenue) AS revenue,
       COUNT(DISTINCT user_id) AS identified_customers
FROM core.fact_orders;

SELECT order_id, lineitem_id, COUNT(*) AS occurrences
FROM core.fact_order_items
GROUP BY order_id, lineitem_id
HAVING COUNT(*) > 1;

SELECT clv_tier, COUNT(*) AS customers, SUM(clv) AS clv
FROM analytics.customer_clv_current
GROUP BY clv_tier;

SELECT * FROM analytics.data_quality_summary ORDER BY check_name;
SELECT * FROM analytics.metric_definitions ORDER BY metric;
