-- The stock stage table and the two aggregate tables.

CREATE TABLE IF NOT EXISTS stg_inventory (              -- from data/inventory_snapshot.csv
    snapshot_date DATE, store_id TEXT, item_id TEXT, on_hand_qty INTEGER,
    created_at TIMESTAMP NOT NULL DEFAULT now(), updated_at TIMESTAMP NOT NULL DEFAULT now(),
    batch_id TEXT NOT NULL DEFAULT 'pending', source_file TEXT NOT NULL DEFAULT 'pending'
);

-- Aggregate 1: one row per store per day.
CREATE TABLE IF NOT EXISTS agg_sales_daily_store (
    order_date    DATE NOT NULL,
    store_sk      BIGINT NOT NULL REFERENCES dim_store (store_sk),
    store_id      TEXT NOT NULL,
    country_code  TEXT NOT NULL,
    region        TEXT NOT NULL,                      -- the region valid on that day
    manager       TEXT NOT NULL,
    orders        INTEGER NOT NULL,
    units         INTEGER NOT NULL,
    amount_local  NUMERIC(14, 2) NOT NULL,
    amount_usd    NUMERIC(14, 2) NOT NULL,
    created_at    TIMESTAMP NOT NULL DEFAULT now(),
    updated_at    TIMESTAMP NOT NULL DEFAULT now(),
    batch_id      TEXT NOT NULL,
    source_file   TEXT NOT NULL,
    PRIMARY KEY (order_date, store_sk)
);

-- Aggregate 2: stock KPIs per store per day.
--   stock_cover_days = total stock / average daily units sold in the 7 days BEFORE the snapshot day
--   out_of_stock_items = number of items with zero stock in that store on that day
CREATE TABLE IF NOT EXISTS agg_inventory_kpi (
    snapshot_date       DATE NOT NULL,
    store_sk            BIGINT NOT NULL REFERENCES dim_store (store_sk),
    store_id            TEXT NOT NULL,
    items_tracked       INTEGER NOT NULL,
    total_on_hand       INTEGER NOT NULL,
    out_of_stock_items  INTEGER NOT NULL,
    avg_daily_units_7d  NUMERIC(12, 2),
    stock_cover_days    NUMERIC(12, 1),
    created_at          TIMESTAMP NOT NULL DEFAULT now(),
    updated_at          TIMESTAMP NOT NULL DEFAULT now(),
    batch_id            TEXT NOT NULL,
    source_file         TEXT NOT NULL,
    PRIMARY KEY (snapshot_date, store_sk)
);
