-- vw_top_products: the top 3 products (items) by revenue in each country in each month.
-- Same logic as day-03/sql/q3_top_products_per_country_month.sql. Works on PostgreSQL and DuckDB.
CREATE OR REPLACE VIEW vw_top_products AS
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
WHERE rank_in_month <= 3;
