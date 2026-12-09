-- Dimensions. Every dimension has a surrogate key (..._sk). The natural key (store_id, item_id, customer_id)
-- comes from the source. -1 is the "unknown" member.
-- Validity dates: effective_from (included) to effective_to (NOT included). The open end is 9999-12-31.
-- The first version of a store or product is valid from 1900-01-01, so a late sale for an early date still
-- finds a version.

CREATE TABLE IF NOT EXISTS dim_date (
    date_sk       INTEGER PRIMARY KEY,         -- 20261207
    full_date     DATE NOT NULL UNIQUE,
    day_of_month  INTEGER NOT NULL,
    day_name      TEXT NOT NULL,
    iso_week      INTEGER NOT NULL,
    month_no      INTEGER NOT NULL,
    month_name    TEXT NOT NULL,
    quarter_no    INTEGER NOT NULL,
    year_no       INTEGER NOT NULL,
    is_weekend    BOOLEAN NOT NULL,
    week_start    DATE,                        -- the Monday of the week (ISO week), used for week-to-date
    month_start   DATE,                        -- the 1st of the month, used for month-to-date and month-over-month
    year_start    DATE,                        -- 1 January, used for year-to-date
    created_at    TIMESTAMP NOT NULL DEFAULT now(),
    updated_at    TIMESTAMP NOT NULL DEFAULT now(),
    batch_id      TEXT NOT NULL,
    source_file   TEXT NOT NULL
);

-- A calendar made before these three columns existed gets them here .
ALTER TABLE dim_date ADD COLUMN IF NOT EXISTS week_start  DATE;
ALTER TABLE dim_date ADD COLUMN IF NOT EXISTS month_start DATE;
ALTER TABLE dim_date ADD COLUMN IF NOT EXISTS year_start  DATE;

-- Store: SCD Type 2 on manager and region (a change = a new row). store_name is Type 1 (overwritten).
CREATE TABLE IF NOT EXISTS dim_store (
    store_sk              BIGSERIAL PRIMARY KEY,
    store_id              TEXT NOT NULL,
    store_name            TEXT NOT NULL,
    country_code          TEXT NOT NULL,
    manager               TEXT NOT NULL,
    region                TEXT NOT NULL,
    effective_from        DATE NOT NULL,
    effective_to          DATE NOT NULL DEFAULT DATE '9999-12-31',
    is_current            BOOLEAN NOT NULL DEFAULT false,
    is_inferred           BOOLEAN NOT NULL DEFAULT false,   -- true = placeholder made because a sale arrived first
    source_effective_from DATE,                              -- the date written in the change file
    created_at            TIMESTAMP NOT NULL DEFAULT now(),
    updated_at            TIMESTAMP NOT NULL DEFAULT now(),
    batch_id              TEXT NOT NULL,
    source_file           TEXT NOT NULL,
    UNIQUE (store_id, effective_from),
    CHECK (effective_from < effective_to)
);
-- the database itself refuses a second current row for the same store
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_store_current ON dim_store (store_id) WHERE is_current;

-- Product: SCD Type 2 on list_price. description, item_type and item_category are Type 1 (fixed in all versions).
CREATE TABLE IF NOT EXISTS dim_product (
    product_sk            BIGSERIAL PRIMARY KEY,
    item_id               TEXT NOT NULL,
    description           TEXT NOT NULL,
    item_type             TEXT,
    item_category         TEXT,
    list_price            NUMERIC(10, 2),
    effective_from        DATE NOT NULL,
    effective_to          DATE NOT NULL DEFAULT DATE '9999-12-31',
    is_current            BOOLEAN NOT NULL DEFAULT false,
    is_inferred           BOOLEAN NOT NULL DEFAULT false,
    source_effective_from DATE,
    created_at            TIMESTAMP NOT NULL DEFAULT now(),
    updated_at            TIMESTAMP NOT NULL DEFAULT now(),
    batch_id              TEXT NOT NULL,
    source_file           TEXT NOT NULL,
    UNIQUE (item_id, effective_from),
    CHECK (effective_from < effective_to)
);
CREATE UNIQUE INDEX IF NOT EXISTS ux_dim_product_current ON dim_product (item_id) WHERE is_current;

-- Customer: SCD Type 1 (one row, the latest values overwrite the old ones).
CREATE TABLE IF NOT EXISTS dim_customer (
    customer_sk   BIGSERIAL PRIMARY KEY,
    customer_id   TEXT NOT NULL UNIQUE,
    customer_name TEXT NOT NULL,
    email         TEXT,
    phone         TEXT,
    country_code  TEXT,
    city_name     TEXT,
    signup_date   DATE,
    is_inferred   BOOLEAN NOT NULL DEFAULT false,
    created_at    TIMESTAMP NOT NULL DEFAULT now(),
    updated_at    TIMESTAMP NOT NULL DEFAULT now(),
    batch_id      TEXT NOT NULL,
    source_file   TEXT NOT NULL
);
