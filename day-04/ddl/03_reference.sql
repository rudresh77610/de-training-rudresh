-- Reference tables: the business-rule mappings (country, channel) and the currency data copied from retailco_database.
-- Every table in this warehouse has the four audit columns: created_at, updated_at, batch_id, source_file.

CREATE TABLE IF NOT EXISTS map_country (
    raw_value     TEXT PRIMARY KEY,            -- upper case, trimmed: 'INDIA', 'IND', 'IN'
    country_code  TEXT NOT NULL CHECK (country_code IN ('IN', 'AE', 'SA')),
    created_at    TIMESTAMP NOT NULL DEFAULT now(),
    updated_at    TIMESTAMP NOT NULL DEFAULT now(),
    batch_id      TEXT NOT NULL,
    source_file   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS map_channel (
    raw_value     TEXT PRIMARY KEY,            -- lower case, trimmed: 'web', 'app', 'store'
    channel       TEXT NOT NULL CHECK (channel IN ('store', 'online', 'marketplace')),
    created_at    TIMESTAMP NOT NULL DEFAULT now(),
    updated_at    TIMESTAMP NOT NULL DEFAULT now(),
    batch_id      TEXT NOT NULL,
    source_file   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS country_ref (
    country_code  TEXT PRIMARY KEY,
    currency_code TEXT NOT NULL,
    timezone      TEXT NOT NULL,
    created_at    TIMESTAMP NOT NULL DEFAULT now(),
    updated_at    TIMESTAMP NOT NULL DEFAULT now(),
    batch_id      TEXT NOT NULL,
    source_file   TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS currency_rates (
    currency_code TEXT NOT NULL,
    rate_date     DATE NOT NULL,
    usd_per_unit  NUMERIC(12, 6) NOT NULL CHECK (usd_per_unit > 0),
    created_at    TIMESTAMP NOT NULL DEFAULT now(),
    updated_at    TIMESTAMP NOT NULL DEFAULT now(),
    batch_id      TEXT NOT NULL,
    source_file   TEXT NOT NULL,
    PRIMARY KEY (currency_code, rate_date)
);
