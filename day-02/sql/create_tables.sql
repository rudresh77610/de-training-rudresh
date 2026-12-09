-- All tables of the API pipeline. Safe to run many times (IF NOT EXISTS).
-- The watermark: the last updated_at that was loaded, one row per source

CREATE TABLE IF NOT EXISTS etl_control (
    source      TEXT PRIMARY KEY,
    watermark   TIMESTAMP NOT NULL
);

-- One row per source per run
CREATE TABLE IF NOT EXISTS etl_run_log (
    id                 SERIAL PRIMARY KEY,
    run_id             TEXT NOT NULL,
    source             TEXT NOT NULL,
    start_time         TIMESTAMP NOT NULL,
    end_time           TIMESTAMP,
    records_extracted  INTEGER DEFAULT 0,
    records_loaded     INTEGER DEFAULT 0,
    records_rejected   INTEGER DEFAULT 0,
    status             TEXT NOT NULL,
    error_message      TEXT
);

-- Records that did not fit the Pydantic model
CREATE TABLE IF NOT EXISTS stg_api_rejects (
    id             SERIAL PRIMARY KEY,
    source         TEXT NOT NULL,
    raw_json       TEXT NOT NULL,
    error_message  TEXT NOT NULL,
    run_id         TEXT NOT NULL,
    rejected_at    TIMESTAMP DEFAULT now()
);

CREATE TABLE IF NOT EXISTS stg_orders (
    order_id      TEXT,
    customer_id   TEXT,
    order_date    DATE,
    quantity      INTEGER,
    country_code  TEXT,
    store_id      TEXT,
    item_id       TEXT,
    item_price    NUMERIC(10, 2),
    status        TEXT,
    updated_at    TIMESTAMP,
    channel       TEXT,
    run_id        TEXT
);

CREATE TABLE IF NOT EXISTS orders (
    order_id      TEXT PRIMARY KEY,
    customer_id   TEXT,
    order_date    DATE,
    quantity      INTEGER,
    country_code  TEXT,
    store_id      TEXT,
    item_id       TEXT,
    item_price    NUMERIC(10, 2),
    status        TEXT,
    updated_at    TIMESTAMP,
    channel       TEXT,
    run_id        TEXT,
    loaded_at     TIMESTAMP DEFAULT now()
);

-- Customers
CREATE TABLE IF NOT EXISTS stg_customers (
    customer_id    TEXT,
    customer_name  TEXT,
    email          TEXT,
    phone          TEXT,
    country_code   TEXT,
    city_name      TEXT,
    signup_date    DATE,
    updated_at     TIMESTAMP,
    run_id         TEXT
);

-- customers is insert-only: every version of a customer is a new row (no overwrite).
-- One version = customer_id + updated_at. Only orders are upserted.
CREATE TABLE IF NOT EXISTS customers (
    customer_id    TEXT,
    customer_name  TEXT,
    email          TEXT,
    phone          TEXT,
    country_code   TEXT,
    city_name      TEXT,
    signup_date    DATE,
    updated_at     TIMESTAMP,
    run_id         TEXT,
    loaded_at      TIMESTAMP DEFAULT now(),
    PRIMARY KEY (customer_id, updated_at)
);

-- One-time fix for a database created earlier, when customer_id alone was the key.
-- It does nothing if the key already has two columns. The rows stay as they are.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM pg_constraint
               WHERE conname = 'customers_pkey' AND conrelid = 'customers'::regclass
                 AND array_length(conkey, 1) = 1) THEN
        ALTER TABLE customers DROP CONSTRAINT customers_pkey;
        ALTER TABLE customers ADD PRIMARY KEY (customer_id, updated_at);
    END IF;
END $$;
