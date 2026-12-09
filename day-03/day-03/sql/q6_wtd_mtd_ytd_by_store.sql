-- Q6. WTD, MTD and YTD sales by store as of a given date.
--
-- How to use: change the one date in the params CTE (a moment in UTC), then run the file.
--
-- Approach and time zones
--   order_date is the LOCAL date of the store, and the UAE and Saudi stores are ahead of UTC (+4 and +3),
--   India is +5:30. One moment can be a different calendar date in each country, for example
--   2026-12-07 22:00 UTC is already 2026-12-08 in Dubai. So the "as of" moment is turned into each
--   country's own local date (AT TIME ZONE UTC, then AT TIME ZONE the country's zone from country_ref),
--   and a store's sales are counted up to its OWN local as-of date, not the UTC date.
--   The periods start on: Monday (week, the ISO week), the 1st of the month, 1 January.
--   Each column adds the USD amounts from the period start up to the local as-of date, both days included.
--   A store with no sale in a period shows 0.
-- Runs on PostgreSQL and DuckDB (DuckDB needs its ICU extension for time zones, it comes with the Python package).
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
    SELECT country_code,
           as_of_local,
           CAST(date_trunc('week',  CAST(as_of_local AS TIMESTAMP)) AS DATE) AS week_start,
           CAST(date_trunc('month', CAST(as_of_local AS TIMESTAMP)) AS DATE) AS month_start,
           CAST(date_trunc('year',  CAST(as_of_local AS TIMESTAMP)) AS DATE) AS year_start
    FROM local_dates
)
SELECT v.store_id,
       v.country_code,
       p.as_of_local,
       ROUND(SUM(CASE WHEN v.order_date BETWEEN p.week_start  AND p.as_of_local THEN v.amount_usd ELSE 0 END), 2) AS wtd_usd,
       ROUND(SUM(CASE WHEN v.order_date BETWEEN p.month_start AND p.as_of_local THEN v.amount_usd ELSE 0 END), 2) AS mtd_usd,
       ROUND(SUM(CASE WHEN v.order_date BETWEEN p.year_start  AND p.as_of_local THEN v.amount_usd ELSE 0 END), 2) AS ytd_usd
FROM v_sales_usd v
JOIN periods p ON p.country_code = v.country_code
GROUP BY v.store_id, v.country_code, p.as_of_local
ORDER BY v.country_code, v.store_id;
