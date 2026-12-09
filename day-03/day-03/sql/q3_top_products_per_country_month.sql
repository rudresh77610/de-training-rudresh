-- Q3. Top N per group: the top 3 products by revenue in each country, each month.
--
-- Approach
--   1. monthly: revenue (quantity x item_price) per country, month and item.
--      The month is the month of the store's local order_date.
--   2. ROW_NUMBER() inside each (country, month), biggest revenue first, ties by item_id.
--      ROW_NUMBER gives exactly 3 rows per group. RANK or DENSE_RANK would return more than 3 when
--      two items tie on revenue. If ties must stay together, replace ROW_NUMBER by DENSE_RANK.
--   3. Keep rank 1 to 3.
--   Revenue is in the local currency of the country (one currency per country, so the ranking is fair),
--   the USD value is shown next to it.
-- The same SQL is the view vw_top_products. Runs on PostgreSQL and DuckDB.
WITH monthly AS (
    SELECT country_code,
           CAST(date_trunc('month', CAST(order_date AS TIMESTAMP)) AS DATE) AS month_start,
           item_id,
           item_type,
           item_category,
           SUM(quantity)     AS units,
           SUM(amount_local) AS revenue_local,
           SUM(amount_usd)   AS revenue_usd
    FROM v_sales_usd
    GROUP BY country_code,
             CAST(date_trunc('month', CAST(order_date AS TIMESTAMP)) AS DATE),
             item_id, item_type, item_category
),
ranked AS (
    SELECT monthly.*,
           ROW_NUMBER() OVER (PARTITION BY country_code, month_start
                              ORDER BY revenue_local DESC, item_id) AS rank_in_month
    FROM monthly
)
SELECT country_code, month_start, rank_in_month, item_id, item_type, item_category,
       units, revenue_local, revenue_usd
FROM ranked
WHERE rank_in_month <= 3
ORDER BY country_code, month_start, rank_in_month;
