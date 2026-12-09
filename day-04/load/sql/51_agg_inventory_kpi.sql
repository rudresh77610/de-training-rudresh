-- Step 51: agg_inventory_kpi, one row per store per snapshot day.
--   total_on_hand       stock of all items of the store
--   out_of_stock_items  items with zero stock
--   avg_daily_units_7d  units sold per day in the 7 days BEFORE the snapshot day (from fact_sales)
--   stock_cover_days    total_on_hand / avg_daily_units_7d (empty when nothing was sold)
TRUNCATE agg_inventory_kpi;
INSERT INTO agg_inventory_kpi (snapshot_date, store_sk, store_id, items_tracked, total_on_hand, out_of_stock_items,
                               avg_daily_units_7d, stock_cover_days, batch_id, source_file)
WITH stock AS (
    SELECT snapshot_date, store_id, COUNT(*) AS items_tracked, SUM(on_hand_qty) AS total_on_hand,
           SUM(CASE WHEN on_hand_qty = 0 THEN 1 ELSE 0 END) AS out_of_stock_items
    FROM stg_inventory
    GROUP BY snapshot_date, store_id
),
daily AS (
    SELECT store_id, order_date, SUM(quantity) AS units FROM fact_sales GROUP BY store_id, order_date
),
with_sales AS (
    SELECT s.*,
           (SELECT SUM(d.units) FROM daily d
            WHERE d.store_id = s.store_id AND d.order_date >= s.snapshot_date - 7 AND d.order_date < s.snapshot_date) / 7.0 AS avg7
    FROM stock s
)
SELECT w.snapshot_date, ds.store_sk, w.store_id, w.items_tracked, w.total_on_hand, w.out_of_stock_items,
       ROUND(w.avg7, 2), CASE WHEN w.avg7 > 0 THEN ROUND(w.total_on_hand / w.avg7, 1) END,
       :'batch_id', 'stg_inventory + fact_sales'
FROM with_sales w
JOIN dim_store ds ON ds.store_id = w.store_id AND w.snapshot_date >= ds.effective_from AND w.snapshot_date < ds.effective_to;
