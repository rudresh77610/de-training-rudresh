-- DuckDB setup: the same table and view names as PostgreSQL, so the query files are the same SQL.
-- Only the clean sales data (day-01/output/clean) is used on this side.
-- Run it from the day-03 folder with setup/run_duckdb.py.
--   clean_sales  = a view over the Parquet files. country and dt come from the folder names (hive partitions).
--   updated_at   = the time inside run_id (run_YYYYMMDD_HHMMSS), the same as in PostgreSQL.
-- Time zone functions (AT TIME ZONE) use the ICU extension, which is built into the DuckDB Python package.

CREATE OR REPLACE VIEW clean_sales AS
SELECT order_id,
       CAST(order_date AS DATE)       AS order_date,
       quantity,
       country_code,
       store_id,
       city_name,
       item_id,
       item_type,
       item_category,
       CAST(item_price AS DECIMAL(10, 2)) AS item_price,
       run_id,
       strptime(substr(run_id, 5), '%Y%m%d_%H%M%S') AS updated_at
FROM read_parquet('../day-01/output/clean/country=*/dt=*/sales.parquet', hive_partitioning = true);

CREATE OR REPLACE TABLE country_ref AS
SELECT * FROM read_csv('data/country_ref.csv', header = true);

CREATE OR REPLACE TABLE currency_rates (
    rate_date      DATE          NOT NULL,
    currency_code  TEXT          NOT NULL CHECK (currency_code IN ('INR', 'AED', 'SAR')),
    usd_per_unit   NUMERIC(12, 6) NOT NULL CHECK (usd_per_unit > 0),
    PRIMARY KEY (currency_code, rate_date)
);
INSERT INTO currency_rates
SELECT CAST(rate_date AS DATE), currency_code, CAST(usd_per_unit AS DECIMAL(12, 6))
FROM read_csv('data/currency_rates.csv', header = true);
