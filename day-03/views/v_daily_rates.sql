-- v_daily_rates: one row for EVERY calendar day and currency, from the first to the last rate date in
-- currency_rates. A day that has no rate of its own gets the latest earlier rate of that currency.
-- It is built from the small currency_rates table only (a few thousand rows), never from the sales table.
-- v_sales_usd joins to it with a plain equality join, which is fast and lets filters and indexes on
-- clean_sales work. Works on PostgreSQL and DuckDB.
CREATE OR REPLACE VIEW v_daily_rates AS
SELECT cur.currency_code,
       d.rate_date,
       r.usd_per_unit
FROM (SELECT DISTINCT currency_code FROM currency_rates) cur
CROSS JOIN (
    SELECT CAST(g AS DATE) AS rate_date
    FROM generate_series((SELECT MIN(rate_date) FROM currency_rates),
                         (SELECT MAX(rate_date) FROM currency_rates),
                         INTERVAL '1 day') AS t(g)
) d
LEFT JOIN LATERAL (
    SELECT cr.usd_per_unit
    FROM currency_rates cr
    WHERE cr.currency_code = cur.currency_code
      AND cr.rate_date <= d.rate_date
    ORDER BY cr.rate_date DESC
    LIMIT 1
) r ON TRUE;
