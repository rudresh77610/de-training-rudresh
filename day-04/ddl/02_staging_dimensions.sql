-- Staging tables for the dimension loads. They are emptied and refilled on every run.
-- They hold the source values as they arrive. batch_id and source_file are filled right after each copy.

CREATE TABLE IF NOT EXISTS stg_store_changes (          -- from data/store_master_changes.csv
    store_id TEXT, store_name TEXT, country_code TEXT, manager TEXT, region TEXT,
    effective_from DATE, changed_at TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT now(), updated_at TIMESTAMP NOT NULL DEFAULT now(),
    batch_id TEXT NOT NULL DEFAULT 'pending', source_file TEXT NOT NULL DEFAULT 'pending'
);

CREATE TABLE IF NOT EXISTS stg_material_changes (       -- from data/material_master_changes.csv
    item_id TEXT, description TEXT, item_type TEXT, item_category TEXT, list_price NUMERIC(10, 2),
    effective_from DATE, changed_at TIMESTAMP,
    created_at TIMESTAMP NOT NULL DEFAULT now(), updated_at TIMESTAMP NOT NULL DEFAULT now(),
    batch_id TEXT NOT NULL DEFAULT 'pending', source_file TEXT NOT NULL DEFAULT 'pending'
);

CREATE TABLE IF NOT EXISTS stg_api_customers (          -- from retailco_database.customers (all versions)
    customer_id TEXT, customer_name TEXT, email TEXT, phone TEXT, country_code TEXT, city_name TEXT,
    signup_date DATE, src_updated_at TIMESTAMP, run_id TEXT,
    created_at TIMESTAMP NOT NULL DEFAULT now(), updated_at TIMESTAMP NOT NULL DEFAULT now(),
    batch_id TEXT NOT NULL DEFAULT 'pending', source_file TEXT NOT NULL DEFAULT 'pending'
);
