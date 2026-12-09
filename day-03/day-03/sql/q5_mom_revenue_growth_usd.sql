-- Q5. Month-over-month growth of revenue by country, in USD.
--
-- Approach
--   1. v_sales_usd gives every sale in USD, converted with the rate of the order date (the store's local date).
--      If that day has no rate, the latest earlier rate is used (see views/v_sales_usd.sql).
--   2. monthly: USD revenue per country per month.
--   3. LAG() brings the previous month of the same country on the same row.
--   4. growth % = (this month - previous month) / previous month x 100.
--      It is only calculated when the previous row really is the month before: if a month is missing,
--      the growth stays NULL and is not compared with an older month.
--      NULLIF avoids a division by zero. The first month of a country has no growth (NULL).
--   days_with_sales shows how much of the month is in the data: the last month is often incomplete,
--   and a growth against a full month then looks too low.
-- Runs on PostgreSQL and DuckDB.
WITH monthly AS (
    SELECT country_code,
           CAST(date_trunc('month', CAST(order_date AS TIMESTAMP)) AS DATE) AS month_start,
           SUM(amount_usd)         AS revenue_usd,
           COUNT(DISTINCT order_date) AS days_with_sales
    FROM v_sales_usd
    GROUP BY country_code, CAST(date_trunc('month', CAST(order_date AS TIMESTAMP)) AS DATE)
),
with_previous AS (
    SELECT monthly.*,
           LAG(month_start)  OVER (PARTITION BY country_code ORDER BY month_start) AS prev_month_start,
           LAG(revenue_usd)  OVER (PARTITION BY country_code ORDER BY month_start) AS prev_revenue_usd
    FROM monthly
)
SELECT country_code,
       month_start,
       ROUND(revenue_usd, 2) AS revenue_usd,
       days_with_sales,
       CASE WHEN prev_month_start = CAST(month_start - INTERVAL '1 month' AS DATE)
            THEN ROUND(prev_revenue_usd, 2) END AS prev_month_revenue_usd,
       CASE WHEN prev_month_start = CAST(month_start - INTERVAL '1 month' AS DATE)
            THEN ROUND(100.0 * (revenue_usd - prev_revenue_usd) / NULLIF(prev_revenue_usd, 0), 2)
       END AS mom_growth_pct
FROM with_previous
ORDER BY country_code, month_start;
