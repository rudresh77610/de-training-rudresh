-- Step 22: dim_customer, SCD Type 1. One row per customer, the newest version overwrites the old values.
-- (The API keeps every version in retailco_database.customers. Here only the newest one is used.)
--   a. pick the newest version of each customer (DISTINCT ON + ORDER BY updated_at DESC)
--   b. INSERT a new customer, or UPDATE the existing row (ON CONFLICT ... DO UPDATE)
--   c. the update runs only when a value really changed, so running it again changes nothing

INSERT INTO dim_customer (customer_id, customer_name, email, phone, country_code, city_name, signup_date,
                          is_inferred, batch_id, source_file)
SELECT c.customer_id, c.customer_name, c.email, c.phone, UPPER(TRIM(c.country_code)), c.city_name, c.signup_date,
       false, :'batch_id', 'retailco_database.customers'
FROM (SELECT DISTINCT ON (customer_id) *
      FROM stg_api_customers
      ORDER BY customer_id, src_updated_at DESC NULLS LAST, run_id DESC) c
ON CONFLICT (customer_id) DO UPDATE SET
    customer_name = EXCLUDED.customer_name, email = EXCLUDED.email, phone = EXCLUDED.phone,
    country_code = EXCLUDED.country_code, city_name = EXCLUDED.city_name, signup_date = EXCLUDED.signup_date,
    is_inferred = false, updated_at = now(), batch_id = EXCLUDED.batch_id, source_file = EXCLUDED.source_file
WHERE (dim_customer.customer_name, dim_customer.email, dim_customer.phone, dim_customer.country_code,
       dim_customer.city_name, dim_customer.signup_date, dim_customer.is_inferred)
      IS DISTINCT FROM (EXCLUDED.customer_name, EXCLUDED.email, EXCLUDED.phone, EXCLUDED.country_code,
                        EXCLUDED.city_name, EXCLUDED.signup_date, false);
