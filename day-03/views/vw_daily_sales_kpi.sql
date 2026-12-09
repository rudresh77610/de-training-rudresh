-- vw_daily_sales_kpi: one row per country per day, with the daily KPIs.
--   orders, units, revenue_local, revenue_usd      the sales of that local day
--   running_revenue_usd                            running total since the first day
--   moving_avg_7d_usd                              average of the last 7 days (the day itself included)
--   days_in_window                                 how many days that average used (7 = a full window)
-- Days without any sale are added with zeros (a calendar is built), so "7 days" always means
-- 7 calendar days. Only countries that have sales are listed.
-- Works on PostgreSQL and DuckDB.

CREATE OR REPLACE VIEW vw_daily_sales_kpi AS
WITH RECURSIVE bounds AS (
    SELECT MIN(order_date) AS first_day, MAX(order_date) AS last_day
    FROM clean_sales
),
calendar(day) AS (
    SELECT first_day FROM bounds
    UNION ALL
    SELECT day + 1 FROM calendar WHERE day < (SELECT last_day FROM bounds)
),
daily AS (
    SELECT country_code,
           order_date,
           COUNT(*)           AS orders,
           SUM(quantity)      AS units,
           SUM(amount_local)  AS revenue_local,
           SUM(amount_usd)    AS revenue_usd
    FROM v_sales_usd
    GROUP BY country_code, order_date
),
grid AS (
    SELECT c.country_code, cal.day
    FROM country_ref c
    CROSS JOIN calendar cal
    WHERE c.country_code IN (SELECT DISTINCT country_code FROM clean_sales)
),
filled AS (
    SELECT g.country_code,
           g.day AS order_date,
           COALESCE(d.orders, 0)         AS orders,
           COALESCE(d.units, 0)          AS units,
           COALESCE(d.revenue_local, 0)  AS revenue_local,
           COALESCE(d.revenue_usd, 0)    AS revenue_usd
    FROM grid g
    LEFT JOIN daily d ON d.country_code = g.country_code AND d.order_date = g.day
)
SELECT country_code,
       order_date,
       orders,
       units,
       revenue_local,
       revenue_usd,
       SUM(revenue_usd) OVER (PARTITION BY country_code ORDER BY order_date
                              ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_revenue_usd,
       ROUND(AVG(revenue_usd) OVER (PARTITION BY country_code ORDER BY order_date
                                    ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS moving_avg_7d_usd,
       COUNT(*) OVER (PARTITION BY country_code ORDER BY order_date
                      ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS days_in_window
FROM filled;
