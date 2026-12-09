-- Copies of the API pipeline tables (database retailco) used for the questions and the reconciliation.
-- Same columns as day-02/sql/create_tables.sql. PostgreSQL only.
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
    loaded_at     TIMESTAMP
);

-- customers keeps every version of a customer (insert-only in the API pipeline)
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
    loaded_at      TIMESTAMP,
    PRIMARY KEY (customer_id, updated_at)
);

CREATE TABLE IF NOT EXISTS stg_api_rejects (
    id             INTEGER,
    source         TEXT,
    raw_json       TEXT,
    error_message  TEXT,
    run_id         TEXT,
    rejected_at    TIMESTAMP
);
