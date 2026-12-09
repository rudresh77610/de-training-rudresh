-- Q5 on the star schema: month-over-month growth of USD revenue by country.
-- Same idea as Day 3 q5, but the data comes from the warehouse:
--   fact_sales already has amount_usd (converted once, at load time, with the rate of the order date),
--   so the v_sales_usd and v_daily_rates views are not needed any more.
--   dim_date gives the month start, so no date_trunc on millions of rows.
-- PostgreSQL.
WITH monthly AS (
    SELECT f.country_code,
           d.month_start,
           SUM(f.amount_usd)             AS revenue_usd,
           COUNT(DISTINCT f.order_date)  AS days_with_sales
    FROM fact_sales f
    JOIN dim_date d ON d.date_sk = f.date_sk
    GROUP BY f.country_code, d.month_start
),
with_previous AS (
    SELECT monthly.*,
           LAG(month_start) OVER (PARTITION BY country_code ORDER BY month_start) AS prev_month_start,
           LAG(revenue_usd) OVER (PARTITION BY country_code ORDER BY month_start) AS prev_revenue_usd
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
