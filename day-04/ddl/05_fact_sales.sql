-- GRAIN of fact_sales: one row is one item line of one order (order_id + item_id), as sold in one store on one order date.

CREATE TABLE IF NOT EXISTS fact_sales (
    sales_sk          BIGSERIAL PRIMARY KEY,
    order_id          TEXT NOT NULL,
    item_id           TEXT NOT NULL,
    order_date        DATE NOT NULL,
    date_sk           INTEGER NOT NULL REFERENCES dim_date (date_sk),
    store_sk          BIGINT  NOT NULL REFERENCES dim_store (store_sk),
    product_sk        BIGINT  NOT NULL REFERENCES dim_product (product_sk),
    customer_sk       BIGINT  NOT NULL REFERENCES dim_customer (customer_sk),
    store_id          TEXT NOT NULL,                  -- natural keys are kept so a late dimension change can re-link the row
    channel           TEXT NOT NULL CHECK (channel IN ('store', 'online', 'marketplace')),
    country_code      TEXT NOT NULL,
    order_status      TEXT,
    quantity          INTEGER NOT NULL CHECK (quantity > 0),
    unit_price_local  NUMERIC(10, 2) NOT NULL,        -- the price charged on the sale
    currency_code     TEXT NOT NULL,
    amount_local      NUMERIC(14, 2) NOT NULL,
    usd_per_unit      NUMERIC(12, 6) NOT NULL,
    amount_usd        NUMERIC(14, 2) NOT NULL,
    created_at        TIMESTAMP NOT NULL DEFAULT now(),
    updated_at        TIMESTAMP NOT NULL DEFAULT now(),
    batch_id          TEXT NOT NULL,
    source_file       TEXT NOT NULL,
    UNIQUE (order_id, item_id)
);
CREATE INDEX IF NOT EXISTS ix_fact_sales_store_date ON fact_sales (store_id, order_date);
