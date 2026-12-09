-- Analytics tables of the API pipeline (built from the orders and customers tables).
-- One row per customer
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_id    TEXT PRIMARY KEY,
    customer_name  TEXT,
    email          TEXT,
    phone          TEXT,
    country_code   TEXT,
    city_name      TEXT,
    signup_date    DATE,
    updated_at     TIMESTAMP
);

-- One row per order, with total_amount = quantity x item_price
CREATE TABLE IF NOT EXISTS fact_orders (
    order_id      TEXT PRIMARY KEY,
    order_date    DATE,
    customer_id   TEXT,
    store_id      TEXT,
    item_id       TEXT,
    country_code  TEXT,
    channel       TEXT,
    status        TEXT,
    quantity      INTEGER,
    item_price    NUMERIC(10, 2),
    total_amount  NUMERIC(12, 2),
    updated_at    TIMESTAMP,
    run_id        TEXT
);
