-- The source tables as they are in retailco_database (only what the scenario test needs).
CREATE TABLE clean_sales (order_id TEXT, order_date DATE, quantity INTEGER, country_code TEXT, store_id TEXT, city_name TEXT,
    item_id TEXT, item_type TEXT, item_category TEXT, item_price NUMERIC(10, 2), run_id TEXT, updated_at TIMESTAMP);
CREATE TABLE orders (order_id TEXT, customer_id TEXT, order_date DATE, quantity INTEGER, country_code TEXT, store_id TEXT,
    item_id TEXT, item_price NUMERIC(10, 2), status TEXT, updated_at TIMESTAMP, channel TEXT, run_id TEXT, loaded_at TIMESTAMP);
CREATE TABLE customers (customer_id TEXT, customer_name TEXT, email TEXT, phone TEXT, country_code TEXT, city_name TEXT,
    signup_date DATE, updated_at TIMESTAMP, run_id TEXT, loaded_at TIMESTAMP);
CREATE TABLE country_ref (country_code TEXT, currency_code TEXT, timezone TEXT);
CREATE TABLE currency_rates (currency_code TEXT, rate_date DATE, usd_per_unit NUMERIC(12, 6));
