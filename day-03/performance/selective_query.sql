-- The kind of query where an index helps: ONE store, ONE month (what a dashboard filter does).
-- Run it as:  psql -d retailco_database -f performance/selective_query.sql  (it uses the bench schema)
SET search_path TO bench;
EXPLAIN (ANALYZE)
SELECT order_date, ROUND(SUM(amount_usd), 2) AS revenue_usd
FROM v_sales_usd
WHERE store_id = 'S007' AND order_date >= DATE '2026-12-01' AND order_date <= DATE '2026-12-31'
GROUP BY order_date ORDER BY order_date;
