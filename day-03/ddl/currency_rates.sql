-- currency_rates: the daily exchange rate of each currency to US dollars.
-- One row per currency per day. Works on PostgreSQL and DuckDB.
--   usd_per_unit = how many USD 1 unit of the currency is worth (1 INR = about 0.0119 USD)
-- The key is (currency_code, rate_date): looking up "the latest rate on or before a date"
-- for one currency can then use the key.
CREATE TABLE IF NOT EXISTS currency_rates (
    rate_date      DATE          NOT NULL,
    currency_code  TEXT          NOT NULL CHECK (currency_code IN ('INR', 'AED', 'SAR')),
    usd_per_unit   NUMERIC(12, 6) NOT NULL CHECK (usd_per_unit > 0),
    PRIMARY KEY (currency_code, rate_date)
);
