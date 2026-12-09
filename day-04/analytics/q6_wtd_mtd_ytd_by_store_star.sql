-- Q6 on the star schema: WTD, MTD and YTD sales by store as of a given moment (UTC).
-- Same logic as Day 3 q6: the moment is turned into each country's own local date, and a store is counted up to
-- ITS local date. The difference: the start of the week, month and year come from dim_date (week_start,
-- month_start, year_start), and the amounts come from fact_sales (already in USD).
-- Change the one date in params and run the file. PostgreSQL.
WITH params AS (
    SELECT CAST('2026-12-07 12:00:00' AS TIMESTAMP) AS as_of_utc
),
local_dates AS (
    SELECT c.country_code,
           CAST((p.as_of_utc AT TIME ZONE 'UTC') AT TIME ZONE c.timezone AS DATE) AS as_of_local
    FROM country_ref c
    CROSS JOIN params p
),
periods AS (
    SELECT l.country_code, l.as_of_local, d.week_start, d.month_start, d.year_start
    FROM local_dates l
    JOIN dim_date d ON d.full_date = l.as_of_local
)
SELECT s.store_id,
       f.country_code,
       p.as_of_local,
       ROUND(SUM(CASE WHEN f.order_date BETWEEN p.week_start  AND p.as_of_local THEN f.amount_usd ELSE 0 END), 2) AS wtd_usd,
       ROUND(SUM(CASE WHEN f.order_date BETWEEN p.month_start AND p.as_of_local THEN f.amount_usd ELSE 0 END), 2) AS mtd_usd,
       ROUND(SUM(CASE WHEN f.order_date BETWEEN p.year_start  AND p.as_of_local THEN f.amount_usd ELSE 0 END), 2) AS ytd_usd
FROM fact_sales f
JOIN dim_store s ON s.store_sk = f.store_sk
JOIN periods p   ON p.country_code = f.country_code
GROUP BY s.store_id, f.country_code, p.as_of_local
ORDER BY f.country_code, s.store_id;
