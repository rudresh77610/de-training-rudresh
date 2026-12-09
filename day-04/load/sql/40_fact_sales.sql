-- Step 40: fact_sales. Every good row of stg_sales looks up the store version and the product version that were
-- valid ON THE ORDER DATE (effective_from <= order_date < effective_to), not today's.
-- Re-running a batch: the unique key (order_id, item_id) + "update only when something changed" means no duplicates
-- and no change to rows that did not change.

-- Safety check: after step 35 (placeholders) every sale has a store and a product version. If not, stop.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM stg_sales s WHERE s.reject_reason IS NULL
               AND (NOT EXISTS (SELECT 1 FROM dim_store d WHERE d.store_id = s.store_id
                                AND s.order_date >= d.effective_from AND s.order_date < d.effective_to)
                 OR NOT EXISTS (SELECT 1 FROM dim_product p WHERE p.item_id = s.item_id
                                AND s.order_date >= p.effective_from AND s.order_date < p.effective_to))) THEN
        RAISE EXCEPTION 'a sale has no store or product version on its order date (gap in a dimension)';
    END IF;
END $$;

INSERT INTO fact_sales (order_id, item_id, order_date, date_sk, store_sk, product_sk, customer_sk, store_id, channel,
                        country_code, order_status, quantity, unit_price_local, currency_code, amount_local,
                        usd_per_unit, amount_usd, batch_id, source_file)
SELECT s.order_id, s.item_id, s.order_date, CAST(to_char(s.order_date, 'YYYYMMDD') AS INTEGER),
       ds.store_sk, dp.product_sk, COALESCE(dc.customer_sk, -1), s.store_id, s.channel,
       s.country_code, s.order_status, s.quantity, s.unit_price_local, s.currency_code, s.amount_local,
       s.usd_per_unit, s.amount_usd, :'batch_id', 'stg_sales'
FROM stg_sales s
JOIN dim_store ds   ON ds.store_id = s.store_id AND s.order_date >= ds.effective_from AND s.order_date < ds.effective_to
JOIN dim_product dp ON dp.item_id  = s.item_id  AND s.order_date >= dp.effective_from AND s.order_date < dp.effective_to
LEFT JOIN dim_customer dc ON dc.customer_id = s.customer_id
WHERE s.reject_reason IS NULL
ON CONFLICT (order_id, item_id) DO UPDATE SET
    order_date = EXCLUDED.order_date, date_sk = EXCLUDED.date_sk, store_sk = EXCLUDED.store_sk,
    product_sk = EXCLUDED.product_sk, customer_sk = EXCLUDED.customer_sk, store_id = EXCLUDED.store_id,
    channel = EXCLUDED.channel, country_code = EXCLUDED.country_code, order_status = EXCLUDED.order_status,
    quantity = EXCLUDED.quantity, unit_price_local = EXCLUDED.unit_price_local, currency_code = EXCLUDED.currency_code,
    amount_local = EXCLUDED.amount_local, usd_per_unit = EXCLUDED.usd_per_unit, amount_usd = EXCLUDED.amount_usd,
    updated_at = now(), batch_id = EXCLUDED.batch_id
WHERE (fact_sales.order_date, fact_sales.date_sk, fact_sales.store_sk, fact_sales.product_sk, fact_sales.customer_sk,
       fact_sales.store_id, fact_sales.channel, fact_sales.country_code, fact_sales.order_status, fact_sales.quantity,
       fact_sales.unit_price_local, fact_sales.currency_code, fact_sales.amount_local, fact_sales.usd_per_unit,
       fact_sales.amount_usd)
      IS DISTINCT FROM
      (EXCLUDED.order_date, EXCLUDED.date_sk, EXCLUDED.store_sk, EXCLUDED.product_sk, EXCLUDED.customer_sk,
       EXCLUDED.store_id, EXCLUDED.channel, EXCLUDED.country_code, EXCLUDED.order_status, EXCLUDED.quantity,
       EXCLUDED.unit_price_local, EXCLUDED.currency_code, EXCLUDED.amount_local, EXCLUDED.usd_per_unit,
       EXCLUDED.amount_usd);

-- LATE-ARRIVING DIMENSION CHANGES 
UPDATE fact_sales f
SET store_sk = ds.store_sk, updated_at = now(), batch_id = :'batch_id'
FROM dim_store ds
WHERE ds.store_id = f.store_id AND f.order_date >= ds.effective_from AND f.order_date < ds.effective_to
  AND f.store_sk <> ds.store_sk;

UPDATE fact_sales f
SET product_sk = dp.product_sk, updated_at = now(), batch_id = :'batch_id'
FROM dim_product dp
WHERE dp.item_id = f.item_id AND f.order_date >= dp.effective_from AND f.order_date < dp.effective_to
  AND f.product_sk <> dp.product_sk;
