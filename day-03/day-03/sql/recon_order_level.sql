-- Order-level reconciliation: the same order found in the files and in the API, field by field.
-- The number of an order is the same on both sides: ORD-IN-000123 (files) is ORD-API-000123 (API).
-- It lists only the orders with a problem:
--   ONLY_IN_FILES_API_REJECTED  not in the API table because the API pipeline rejected it (in stg_api_rejects)
--   ONLY_IN_FILES               missing in the API table, and not rejected: this is a real gap
--   ONLY_IN_API                 in the API table, missing in the files
--   DIFFERENT_VALUES           on both sides, but date, country, store, item, quantity or price differ
-- PostgreSQL only.
WITH f AS (
    SELECT split_part(order_id, '-', 3) AS order_no, * FROM src_file_orders
),
a AS (
    SELECT split_part(order_id, '-', 3) AS order_no, * FROM orders
),
rejected AS (
    SELECT DISTINCT split_part(raw_json::jsonb ->> 'order_id', '-', 3) AS order_no
    FROM stg_api_rejects
    WHERE source = 'orders'
)
SELECT COALESCE(f.order_no, a.order_no) AS order_no,
       f.order_id        AS file_order_id,
       a.order_id        AS api_order_id,
       f.order_date_raw  AS file_order_date,
       a.order_date      AS api_order_date,
       f.country_code    AS file_country,
       a.country_code    AS api_country,
       f.quantity        AS file_quantity,
       a.quantity        AS api_quantity,
       f.item_price      AS file_price,
       a.item_price      AS api_price,
       CASE WHEN a.order_no IS NULL AND r.order_no IS NOT NULL THEN 'ONLY_IN_FILES_API_REJECTED'
            WHEN a.order_no IS NULL                            THEN 'ONLY_IN_FILES'
            WHEN f.order_no IS NULL                            THEN 'ONLY_IN_API'
            ELSE 'DIFFERENT_VALUES'
       END AS issue
FROM f
FULL OUTER JOIN a ON a.order_no = f.order_no
LEFT JOIN rejected r ON r.order_no = COALESCE(f.order_no, a.order_no)
WHERE f.order_no IS NULL
   OR a.order_no IS NULL
   OR f.order_date_raw IS DISTINCT FROM CAST(a.order_date AS TEXT)
   OR f.country_code   IS DISTINCT FROM a.country_code
   OR f.store_id       IS DISTINCT FROM a.store_id
   OR f.item_id        IS DISTINCT FROM a.item_id
   OR f.quantity       IS DISTINCT FROM a.quantity
   OR f.item_price     IS DISTINCT FROM a.item_price
ORDER BY issue, order_no;
