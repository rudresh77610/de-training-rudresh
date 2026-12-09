-- clean_sales (PostgreSQL): the clean sales rows of the file pipeline (day-01/output/clean).
-- In DuckDB this name is a VIEW over the Parquet files (see setup/duckdb_setup.sql), so the
-- query files are the same SQL on both engines.
--   order_date  = the local business date of the store
--   updated_at  = when the row was written: the time inside run_id (UTC), run_YYYYMMDD_HHMMSS
-- There is no primary key on purpose: query q1 removes duplicate order lines.
CREATE TABLE IF NOT EXISTS clean_sales (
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
