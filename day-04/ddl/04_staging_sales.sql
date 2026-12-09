-- Staging tables for the sales load. They are emptied and refilled on every run.
-- stg_sales holds the cleaned, mapped sales rows. A row with a reject_reason is NOT loaded into fact_sales.

CREATE TABLE IF NOT EXISTS stg_clean_sales (            -- from retailco_database.clean_sales (Day 1 files)
    order_id TEXT, order_date DATE, quantity INTEGER, country_code TEXT, store_id TEXT, city_name TEXT,
    item_id TEXT, item_type TEXT, item_category TEXT, item_price NUMERIC(10, 2), run_id TEXT,
    src_updated_at TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT now(), updated_at TIMESTAMP NOT NULL DEFAULT now(),
    batch_id TEXT NOT NULL DEFAULT 'pending', source_file TEXT NOT NULL DEFAULT 'pending'
);

CREATE TABLE IF NOT EXISTS stg_api_orders (             -- from retailco_database.orders (Day 2 API)
    order_id TEXT, customer_id TEXT, order_date DATE, quantity INTEGER, country_code TEXT, store_id TEXT,
    item_id TEXT, item_price NUMERIC(10, 2), status TEXT, src_updated_at TIMESTAMP, channel TEXT, run_id TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT now(), updated_at TIMESTAMP NOT NULL DEFAULT now(),
    batch_id TEXT NOT NULL DEFAULT 'pending', source_file TEXT NOT NULL DEFAULT 'pending'
);

CREATE TABLE IF NOT EXISTS stg_country_ref (country_code TEXT, currency_code TEXT, timezone TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT now(), updated_at TIMESTAMP NOT NULL DEFAULT now(),
    batch_id TEXT NOT NULL DEFAULT 'pending', source_file TEXT NOT NULL DEFAULT 'pending');

CREATE TABLE IF NOT EXISTS stg_currency_rates (rate_date DATE, currency_code TEXT, usd_per_unit NUMERIC(12, 6),
    created_at TIMESTAMP NOT NULL DEFAULT now(), updated_at TIMESTAMP NOT NULL DEFAULT now(),
    batch_id TEXT NOT NULL DEFAULT 'pending', source_file TEXT NOT NULL DEFAULT 'pending');

-- The cleaned sales: one row per order line, newest copy, mapped country and channel, amounts in local currency
-- and USD. A row with a reject_reason is NOT loaded into fact_sales (it stays here so it can be counted).

CREATE TABLE IF NOT EXISTS stg_sales (
    order_id TEXT NOT NULL, item_id TEXT NOT NULL, order_no TEXT,
    order_date DATE, quantity INTEGER, country_code TEXT, store_id TEXT,
    item_type TEXT, item_category TEXT,
    customer_id TEXT, channel TEXT, order_status TEXT,
    currency_code TEXT, unit_price_local NUMERIC(10, 2), amount_local NUMERIC(14, 2),
    usd_per_unit NUMERIC(12, 6), amount_usd NUMERIC(14, 2),
    reject_reason TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT now(), updated_at TIMESTAMP NOT NULL DEFAULT now(),
    batch_id TEXT NOT NULL DEFAULT 'pending', source_file TEXT NOT NULL DEFAULT 'pending',
    PRIMARY KEY (order_id, item_id)
);
