-- Every fact row must point to the store version and the product version that were valid ON ITS ORDER DATE,
-- and its date key must be its order date. Rows returned = fact rows that point to the wrong version.
SELECT f.order_id, f.item_id, f.order_date, 'STORE_VERSION' AS problem
FROM fact_sales f
JOIN dim_store s ON s.store_sk = f.store_sk
WHERE NOT (f.order_date >= s.effective_from AND f.order_date < s.effective_to AND s.store_id = f.store_id)
UNION ALL
SELECT f.order_id, f.item_id, f.order_date, 'PRODUCT_VERSION'
FROM fact_sales f
JOIN dim_product p ON p.product_sk = f.product_sk
WHERE NOT (f.order_date >= p.effective_from AND f.order_date < p.effective_to AND p.item_id = f.item_id)
UNION ALL
SELECT f.order_id, f.item_id, f.order_date, 'DATE_KEY'
FROM fact_sales f
JOIN dim_date d ON d.date_sk = f.date_sk
WHERE d.full_date <> f.order_date
