-- Step 11: the reference data the sales load needs. Safe to run again and again (nothing is duplicated).
--   business rule 1: country code mapping, business rule 2: channel mapping, and the currency tables.
-- :'batch_id' is the id of this run (a psql variable).

-- Business rule 1: country code mapping (India / IND / IN all become IN)
INSERT INTO map_country (raw_value, country_code, batch_id, source_file) VALUES
    ('IN', 'IN', :'batch_id', 'load/sql/11_prepare_reference.sql'), ('IND', 'IN', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('INDIA', 'IN', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('AE', 'AE', :'batch_id', 'load/sql/11_prepare_reference.sql'), ('ARE', 'AE', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('UAE', 'AE', :'batch_id', 'load/sql/11_prepare_reference.sql'), ('UNITED ARAB EMIRATES', 'AE', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('SA', 'SA', :'batch_id', 'load/sql/11_prepare_reference.sql'), ('SAU', 'SA', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('KSA', 'SA', :'batch_id', 'load/sql/11_prepare_reference.sql'), ('SAUDI ARABIA', 'SA', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('SAUDI', 'SA', :'batch_id', 'load/sql/11_prepare_reference.sql')
ON CONFLICT (raw_value) DO UPDATE SET country_code = EXCLUDED.country_code, updated_at = now(), batch_id = EXCLUDED.batch_id
WHERE map_country.country_code IS DISTINCT FROM EXCLUDED.country_code;

-- Business rule 2: distribution channel mapping. The API sends web, app, store. Everything becomes
-- store, online or marketplace. An order that has no channel (old records, or no API match) is treated as store.
INSERT INTO map_channel (raw_value, channel, batch_id, source_file) VALUES
    ('store', 'store', :'batch_id', 'load/sql/11_prepare_reference.sql'), ('pos', 'store', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('in-store', 'store', :'batch_id', 'load/sql/11_prepare_reference.sql'), ('instore', 'store', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('offline', 'store', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('online', 'online', :'batch_id', 'load/sql/11_prepare_reference.sql'), ('web', 'online', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('website', 'online', :'batch_id', 'load/sql/11_prepare_reference.sql'), ('app', 'online', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('mobile', 'online', :'batch_id', 'load/sql/11_prepare_reference.sql'), ('ecom', 'online', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('marketplace', 'marketplace', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('market place', 'marketplace', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('amazon', 'marketplace', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('flipkart', 'marketplace', :'batch_id', 'load/sql/11_prepare_reference.sql'),
    ('noon', 'marketplace', :'batch_id', 'load/sql/11_prepare_reference.sql')
ON CONFLICT (raw_value) DO UPDATE SET channel = EXCLUDED.channel, updated_at = now(), batch_id = EXCLUDED.batch_id
WHERE map_channel.channel IS DISTINCT FROM EXCLUDED.channel;

-- currency tables, copied from retailco_database
INSERT INTO country_ref (country_code, currency_code, timezone, batch_id, source_file)
SELECT country_code, currency_code, timezone, :'batch_id', 'retailco_database.country_ref' FROM stg_country_ref
ON CONFLICT (country_code) DO UPDATE SET currency_code = EXCLUDED.currency_code, timezone = EXCLUDED.timezone,
    updated_at = now(), batch_id = EXCLUDED.batch_id
WHERE (country_ref.currency_code, country_ref.timezone) IS DISTINCT FROM (EXCLUDED.currency_code, EXCLUDED.timezone);

INSERT INTO currency_rates (currency_code, rate_date, usd_per_unit, batch_id, source_file)
SELECT currency_code, rate_date, usd_per_unit, :'batch_id', 'retailco_database.currency_rates' FROM stg_currency_rates
ON CONFLICT (currency_code, rate_date) DO UPDATE SET usd_per_unit = EXCLUDED.usd_per_unit,
    updated_at = now(), batch_id = EXCLUDED.batch_id
WHERE currency_rates.usd_per_unit IS DISTINCT FROM EXCLUDED.usd_per_unit;
