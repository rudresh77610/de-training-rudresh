-- Q7. Running total and 7-day moving average of daily sales (all countries together, in USD).
--
-- Approach
--   1. calendar: a row for every day from the first to the last sale day (recursive CTE).
--      A day without sales must exist as 0, otherwise "the last 7 rows" would reach back more than 7 days.
--   2. daily: USD sales per local order_date. LEFT JOIN the calendar and COALESCE the empty days to 0.
--   3. Window functions over the days, in date order:
--        running_total_usd  = SUM(...) from the first day to this day
--        moving_avg_7d_usd  = AVG(...) over this day and the 6 days before (ROWS BETWEEN 6 PRECEDING AND CURRENT ROW)
--        days_in_window     = how many days that average really used. It is below 7 at the start,
--                             where the first 6 days have a shorter window. Use only days_in_window = 7 for trend work.
-- Runs on PostgreSQL and DuckDB.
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
    SELECT order_date, SUM(amount_usd) AS sales_usd
    FROM v_sales_usd
    GROUP BY order_date
),
filled AS (
    SELECT cal.day AS order_date, COALESCE(d.sales_usd, 0) AS sales_usd
    FROM calendar cal
    LEFT JOIN daily d ON d.order_date = cal.day
)
SELECT order_date,
       ROUND(sales_usd, 2) AS sales_usd,
       ROUND(SUM(sales_usd) OVER (ORDER BY order_date
                                  ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW), 2) AS running_total_usd,
       ROUND(AVG(sales_usd) OVER (ORDER BY order_date
                                  ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS moving_avg_7d_usd,
       COUNT(*) OVER (ORDER BY order_date
                      ROWS BETWEEN 6 PRECEDING AND CURRENT ROW) AS days_in_window
FROM filled
ORDER BY order_date;
