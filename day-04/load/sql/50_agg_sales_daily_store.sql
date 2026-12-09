-- Step 50: agg_sales_daily_store, one row per store per day. It is rebuilt completely from fact_sales (at this size a
-- full rebuild is simple and always correct, also after late sales and re-links).
TRUNCATE agg_sales_daily_store;
INSERT INTO agg_sales_daily_store (order_date, store_sk, store_id, country_code, region, manager, orders, units,
                                   amount_local, amount_usd, batch_id, source_file)
SELECT f.order_date, f.store_sk, d.store_id, d.country_code, d.region, d.manager,
       COUNT(DISTINCT f.order_id), SUM(f.quantity), SUM(f.amount_local), SUM(f.amount_usd),
       :'batch_id', 'fact_sales'
FROM fact_sales f
JOIN dim_store d ON d.store_sk = f.store_sk
GROUP BY f.order_date, f.store_sk, d.store_id, d.country_code, d.region, d.manager;
