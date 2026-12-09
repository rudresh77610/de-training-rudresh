-- Step 35: LATE-ARRIVING DIMENSIONS.
-- A sale (or a stock row) may name a store, product or customer that is not in its dimension yet.
-- Instead of dropping the sale, a placeholder ("inferred member") is inserted with the real natural key and the
-- text UNKNOWN. The sale is linked to it. When the real row arrives in the change file, step 30, 31 or 32 overwrites
-- the placeholder IN PLACE (same surrogate key), so the sale never has to be moved.

INSERT INTO dim_store (store_id, store_name, country_code, manager, region, effective_from, effective_to,
                       is_current, is_inferred, batch_id, source_file)
SELECT x.store_id, 'UNKNOWN', x.country_code, 'UNKNOWN', 'UNKNOWN', DATE '1900-01-01', DATE '9999-12-31',
       true, true, :'batch_id', 'inferred from sales or stock'
FROM (SELECT DISTINCT ON (store_id) store_id, country_code FROM stg_sales WHERE reject_reason IS NULL ORDER BY store_id
      ) x
WHERE NOT EXISTS (SELECT 1 FROM dim_store d WHERE d.store_id = x.store_id)
ON CONFLICT (store_id, effective_from) DO NOTHING;

INSERT INTO dim_store (store_id, store_name, country_code, manager, region, effective_from, effective_to,
                       is_current, is_inferred, batch_id, source_file)
SELECT DISTINCT i.store_id, 'UNKNOWN', 'XX', 'UNKNOWN', 'UNKNOWN', DATE '1900-01-01', DATE '9999-12-31',
       true, true, :'batch_id', 'inferred from sales or stock'
FROM stg_inventory i
WHERE NOT EXISTS (SELECT 1 FROM dim_store d WHERE d.store_id = i.store_id)
ON CONFLICT (store_id, effective_from) DO NOTHING;

INSERT INTO dim_product (item_id, description, item_type, item_category, list_price, effective_from, effective_to,
                         is_current, is_inferred, batch_id, source_file)
SELECT x.item_id, 'UNKNOWN', x.item_type, x.item_category, NULL, DATE '1900-01-01', DATE '9999-12-31',
       true, true, :'batch_id', 'inferred from sales'
FROM (SELECT DISTINCT ON (item_id) item_id, item_type, item_category FROM stg_sales
      WHERE reject_reason IS NULL ORDER BY item_id) x
WHERE NOT EXISTS (SELECT 1 FROM dim_product d WHERE d.item_id = x.item_id)
ON CONFLICT (item_id, effective_from) DO NOTHING;

INSERT INTO dim_customer (customer_id, customer_name, is_inferred, batch_id, source_file)
SELECT DISTINCT s.customer_id, 'UNKNOWN', true, :'batch_id', 'inferred from sales'
FROM stg_sales s
WHERE s.reject_reason IS NULL AND s.customer_id IS NOT NULL
  AND NOT EXISTS (SELECT 1 FROM dim_customer d WHERE d.customer_id = s.customer_id)
ON CONFLICT (customer_id) DO NOTHING;
