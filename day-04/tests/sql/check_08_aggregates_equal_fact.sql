-- agg_sales_daily_store must add up to fact_sales (rows returned = a measure that differs).
WITH f AS (SELECT COUNT(DISTINCT order_id) AS orders, SUM(quantity) AS units, SUM(amount_local) AS local_amount,
                  SUM(amount_usd) AS usd_amount FROM fact_sales),
     a AS (SELECT SUM(orders) AS orders, SUM(units) AS units, SUM(amount_local) AS local_amount,
                  SUM(amount_usd) AS usd_amount FROM agg_sales_daily_store)
SELECT 'amount_usd' AS measure, f.usd_amount AS fact_total, a.usd_amount AS agg_total FROM f, a WHERE f.usd_amount IS DISTINCT FROM a.usd_amount
UNION ALL SELECT 'amount_local', f.local_amount, a.local_amount FROM f, a WHERE f.local_amount IS DISTINCT FROM a.local_amount
UNION ALL SELECT 'units', f.units, a.units FROM f, a WHERE f.units IS DISTINCT FROM a.units
UNION ALL SELECT 'orders', f.orders, a.orders FROM f, a WHERE f.orders IS DISTINCT FROM a.orders
