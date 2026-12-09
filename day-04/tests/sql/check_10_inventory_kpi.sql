-- agg_inventory_kpi must agree with the stock rows and with the sales, worked out again from scratch:
--   items, total stock and out-of-stock items per store and day (from stg_inventory)
--   average daily units of the 7 days before the day, and stock cover = total stock / that average (from fact_sales)
WITH stock AS (
    SELECT snapshot_date, store_id, COUNT(*) AS items, SUM(on_hand_qty) AS total,
           SUM(CASE WHEN on_hand_qty = 0 THEN 1 ELSE 0 END) AS oos
    FROM stg_inventory GROUP BY snapshot_date, store_id
),
expected AS (
    SELECT s.*,
           (SELECT SUM(f.quantity) FROM fact_sales f
            WHERE f.store_id = s.store_id AND f.order_date >= s.snapshot_date - 7 AND f.order_date < s.snapshot_date) / 7.0 AS avg7
    FROM stock s
)
SELECT e.snapshot_date, e.store_id, 'MISSING_IN_KPI' AS problem
FROM expected e
LEFT JOIN agg_inventory_kpi k ON k.snapshot_date = e.snapshot_date AND k.store_id = e.store_id
WHERE k.store_id IS NULL
UNION ALL
SELECT e.snapshot_date, e.store_id, 'ITEMS_TOTAL_OR_OUT_OF_STOCK_DIFFERS'
FROM expected e
JOIN agg_inventory_kpi k ON k.snapshot_date = e.snapshot_date AND k.store_id = e.store_id
WHERE e.items <> k.items_tracked OR e.total <> k.total_on_hand OR e.oos <> k.out_of_stock_items
UNION ALL
SELECT e.snapshot_date, e.store_id, 'AVERAGE_OR_COVER_DAYS_DIFFERS'
FROM expected e
JOIN agg_inventory_kpi k ON k.snapshot_date = e.snapshot_date AND k.store_id = e.store_id
WHERE k.avg_daily_units_7d IS DISTINCT FROM ROUND(e.avg7, 2)
   OR k.stock_cover_days IS DISTINCT FROM CASE WHEN e.avg7 > 0 THEN ROUND(e.total / e.avg7, 1) END
