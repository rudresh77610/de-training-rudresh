-- Benchmark data (PostgreSQL): a LARGE copy of the tables in their own schema "bench", so the real tables
-- are not touched. clean_sales gets 2,000,000 rows over 2025 and 2026 (fixed formulas, no random numbers,
-- so every run gives the same data). The query files run on it with:  SET search_path TO bench;
DROP SCHEMA IF EXISTS bench CASCADE;
CREATE SCHEMA bench;
SET search_path TO bench;

CREATE TABLE country_ref   (LIKE public.country_ref   INCLUDING ALL);
CREATE TABLE currency_rates (LIKE public.currency_rates INCLUDING ALL);
INSERT INTO country_ref    SELECT * FROM public.country_ref;
INSERT INTO currency_rates SELECT * FROM public.currency_rates;

CREATE TABLE clean_sales (
    order_id       TEXT          NOT NULL,
    order_date     DATE          NOT NULL,
    quantity       INTEGER       NOT NULL,
    country_code   TEXT          NOT NULL,
    store_id       TEXT          NOT NULL,
    city_name      TEXT,
    item_id        TEXT          NOT NULL,
    item_type      TEXT,
    item_category  TEXT,
    item_price     NUMERIC(10, 2) NOT NULL,
    run_id         TEXT          NOT NULL,
    updated_at     TIMESTAMP     NOT NULL
);

INSERT INTO clean_sales
SELECT 'ORD-' || c.country_code || '-' || LPAD(g::text, 7, '0'),
       DATE '2025-01-01' + ((g * 7919) % 730)::int,                     -- 730 days
       1 + (g % 10),
       c.country_code,
       'S' || LPAD((1 + (g * 31) % 100)::text, 3, '0'),                  -- 100 stores
       NULL,
       'I' || LPAD((1 + (g * 17) % 22)::text, 3, '0'),                   -- 22 items
       NULL, NULL,
       ROUND((1 + ((g * 13) % 5900) / 100.0)::numeric, 2),
       'run_20261207_120000',
       TIMESTAMP '2026-12-07 12:00:00'
FROM generate_series(1::bigint, 2000000::bigint) AS g
JOIN country_ref c ON c.country_code = (ARRAY['IN', 'AE', 'SA'])[1 + (g % 3)];

ANALYZE clean_sales;
