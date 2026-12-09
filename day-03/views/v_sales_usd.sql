-- v_sales_usd: every clean sale with its amount in local currency and in USD.
-- Base view for questions 5, 6, 7 and the two KPI views. Works on PostgreSQL and DuckDB.
--
-- The rate: order_date is the store's LOCAL date, and the rate of that same date is used (v_daily_rates).
-- If a day has no rate, v_daily_rates already holds the latest earlier rate of that currency.
-- A sale before the first rate, or after the last rate date, gets NULL in usd_per_unit and amount_usd,
-- so a missing rate is visible and never turns into a silent zero.
--
-- Speed: the first version looked up the rate once for every sales row (millions of index probes) and the
-- second one used SELECT DISTINCT over the whole sales table. Now the rates are prepared once, from the small
-- rates table, and joined with a normal equality join. Filters on clean_sales can use an index.
CREATE OR REPLACE VIEW v_sales_usd AS
SELECT s.order_id,
       s.order_date,
       s.country_code,
       s.store_id,
       s.item_id,
       s.item_type,
       s.item_category,
       s.quantity,
       s.item_price,
       c.currency_code,
       s.quantity * s.item_price AS amount_local,
       dr.usd_per_unit,
       ROUND(s.quantity * s.item_price * dr.usd_per_unit, 2) AS amount_usd
FROM clean_sales s
JOIN country_ref c ON c.country_code = s.country_code
LEFT JOIN v_daily_rates dr ON dr.currency_code = c.currency_code
                          AND dr.rate_date = s.order_date;
