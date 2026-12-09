-- No order line twice in the fact, no natural key twice in dim_customer, and the audit columns are filled
-- (the stage placeholder 'pending' must never reach a real table).
SELECT order_id AS key_value, 'DUPLICATE_FACT_LINE' AS problem FROM fact_sales GROUP BY order_id, item_id HAVING COUNT(*) > 1
UNION ALL
SELECT customer_id, 'DUPLICATE_CUSTOMER' FROM dim_customer GROUP BY customer_id HAVING COUNT(*) > 1
UNION ALL SELECT order_id, 'AUDIT_fact_sales' FROM fact_sales WHERE batch_id IN ('', 'pending') OR source_file IN ('', 'pending') OR created_at IS NULL OR updated_at IS NULL
UNION ALL SELECT store_id, 'AUDIT_dim_store' FROM dim_store WHERE batch_id IN ('', 'pending') OR source_file IN ('', 'pending')
UNION ALL SELECT item_id, 'AUDIT_dim_product' FROM dim_product WHERE batch_id IN ('', 'pending') OR source_file IN ('', 'pending')
UNION ALL SELECT customer_id, 'AUDIT_dim_customer' FROM dim_customer WHERE batch_id IN ('', 'pending') OR source_file IN ('', 'pending')
UNION ALL SELECT CAST(date_sk AS TEXT), 'AUDIT_dim_date' FROM dim_date WHERE batch_id IN ('', 'pending') OR source_file IN ('', 'pending')
UNION ALL SELECT CAST(order_date AS TEXT), 'AUDIT_agg_sales' FROM agg_sales_daily_store WHERE batch_id IN ('', 'pending')
UNION ALL SELECT CAST(snapshot_date AS TEXT), 'AUDIT_agg_inventory' FROM agg_inventory_kpi WHERE batch_id IN ('', 'pending')
