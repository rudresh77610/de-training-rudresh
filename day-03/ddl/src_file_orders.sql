-- src_file_orders: every row of the raw source files (day-01/data/*.csv and *.json), as they are.
-- Nothing is rejected here: it is the "source" side of the reconciliation.
-- order_date_raw and country_code are kept as text (cleaned only by trim and upper case),
-- because a bad value such as 2026-13-45 or XX is part of what has to be reconciled.
-- quantity and item_price are NULL when the file value is not a number.
CREATE TABLE IF NOT EXISTS src_file_orders (
    source_file     TEXT,
    order_id        TEXT,
    order_date_raw  TEXT,
    quantity        NUMERIC,
    country_code    TEXT,
    store_id        TEXT,
    item_id         TEXT,
    item_price      NUMERIC
);
