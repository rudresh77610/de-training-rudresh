-- Step 10: things the dimensions need before any real data. Safe to run again and again (nothing is duplicated).
--   the "unknown" member of each dimension (key -1) and the calendar.
-- :'batch_id' is the id of this run (a psql variable).

INSERT INTO dim_store (store_sk, store_id, store_name, country_code, manager, region, effective_from, effective_to,
                       is_current, is_inferred, batch_id, source_file)
VALUES (-1, 'UNKNOWN', 'UNKNOWN', 'XX', 'UNKNOWN', 'UNKNOWN', DATE '1900-01-01', DATE '9999-12-31', true, false, :'batch_id', 'load/sql/10_prepare_dimensions.sql')
ON CONFLICT (store_sk) DO NOTHING;

INSERT INTO dim_product (product_sk, item_id, description, effective_from, effective_to, is_current, is_inferred, batch_id, source_file)
VALUES (-1, 'UNKNOWN', 'UNKNOWN', DATE '1900-01-01', DATE '9999-12-31', true, false, :'batch_id', 'load/sql/10_prepare_dimensions.sql')
ON CONFLICT (product_sk) DO NOTHING;

INSERT INTO dim_customer (customer_sk, customer_id, customer_name, is_inferred, batch_id, source_file)
VALUES (-1, 'UNKNOWN', 'UNKNOWN', false, :'batch_id', 'load/sql/10_prepare_dimensions.sql')
ON CONFLICT (customer_sk) DO NOTHING;

-- the calendar, 2025 to 2027
INSERT INTO dim_date (date_sk, full_date, day_of_month, day_name, iso_week, month_no, month_name, quarter_no,
                      year_no, is_weekend, week_start, month_start, year_start, batch_id, source_file)
SELECT CAST(to_char(d, 'YYYYMMDD') AS INTEGER), CAST(d AS DATE), CAST(EXTRACT(day FROM d) AS INTEGER),
       trim(to_char(d, 'Day')), CAST(EXTRACT(week FROM d) AS INTEGER), CAST(EXTRACT(month FROM d) AS INTEGER),
       trim(to_char(d, 'Month')), CAST(EXTRACT(quarter FROM d) AS INTEGER), CAST(EXTRACT(year FROM d) AS INTEGER),
       EXTRACT(isodow FROM d) IN (6, 7),
       CAST(date_trunc('week', d) AS DATE), CAST(date_trunc('month', d) AS DATE), CAST(date_trunc('year', d) AS DATE),
       :'batch_id', 'generated'
FROM generate_series(DATE '2025-01-01', DATE '2027-12-31', INTERVAL '1 day') AS d
ON CONFLICT (date_sk) DO NOTHING;

-- A calendar made by an older version has no week, month or year start dates: fill them in.
UPDATE dim_date
SET week_start = CAST(date_trunc('week', full_date) AS DATE),
    month_start = CAST(date_trunc('month', full_date) AS DATE),
    year_start = CAST(date_trunc('year', full_date) AS DATE),
    updated_at = now(), batch_id = :'batch_id'
WHERE week_start IS NULL OR month_start IS NULL OR year_start IS NULL;
