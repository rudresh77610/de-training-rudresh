-- vw_reconciliation (PostgreSQL only): the source files (Day 1) against the API tables (Day 2),
-- by country and order date. One row per (country_code, order_date).
--
--   file side : every raw row of day-01/data (table src_file_orders), nothing removed
--   api side  : the rows that reached the table orders, plus the rows the API pipeline REJECTED
--               (stg_api_rejects), because a rejected order is not lost: it is accounted for
--
--   unexplained_rows = file_rows - api_rows - api_rejected_rows     (0 when every row is accounted for)
--   status:
--     MATCH                 same rows and same amount on both sides, nothing rejected
--     EXPLAINED_BY_REJECTS  the difference is exactly the rows the API pipeline rejected
--     MISMATCH              something is still unexplained (rows or amount)
--     ONLY_IN_FILES         this country and date has rows only in the files
--     ONLY_IN_API           this country and date has rows only in the API tables
-- order_date is text because a bad date such as 2026-13-45 is part of what is reconciled.
-- Amounts are quantity x item_price in local currency.


CREATE OR REPLACE VIEW vw_reconciliation AS
WITH file_side AS (
    SELECT COALESCE(country_code, '(none)')  AS country_code,
           COALESCE(order_date_raw, '(none)') AS order_date,
           COUNT(*)                           AS file_rows,
           COALESCE(SUM(quantity * item_price), 0) AS file_amount
    FROM src_file_orders
    GROUP BY 1, 2
),
api_side AS (
    SELECT COALESCE(country_code, '(none)')            AS country_code,
           COALESCE(CAST(order_date AS TEXT), '(none)') AS order_date,
           COUNT(*)                                     AS api_rows,
           COALESCE(SUM(quantity * item_price), 0)      AS api_amount
    FROM orders
    GROUP BY 1, 2
),
reject_rows AS (
    SELECT raw_json::jsonb AS j
    FROM stg_api_rejects
    WHERE source = 'orders'
),
rejects AS (
    SELECT COALESCE(UPPER(TRIM(j ->> 'country_code')), '(none)') AS country_code,
           COALESCE(j ->> 'order_date', '(none)')                AS order_date,
           COUNT(*)                                              AS api_rejected_rows,
           COALESCE(SUM(CASE WHEN (j ->> 'quantity') ~ '^-?[0-9]+$'
                              AND (j ->> 'item_price') ~ '^-?[0-9]+(\.[0-9]+)?$'
                             THEN (j ->> 'quantity')::numeric * (j ->> 'item_price')::numeric
                        END), 0)                                 AS api_rejected_amount
    FROM reject_rows
    GROUP BY 1, 2
),
keys AS (
    SELECT country_code, order_date FROM file_side
    UNION
    SELECT country_code, order_date FROM api_side
    UNION
    SELECT country_code, order_date FROM rejects
),
joined AS (
    SELECT k.country_code,
           k.order_date,
           COALESCE(f.file_rows, 0)            AS file_rows,
           COALESCE(a.api_rows, 0)             AS api_rows,
           COALESCE(r.api_rejected_rows, 0)    AS api_rejected_rows,
           COALESCE(f.file_amount, 0)          AS file_amount,
           COALESCE(a.api_amount, 0)           AS api_amount,
           COALESCE(r.api_rejected_amount, 0)  AS api_rejected_amount
    FROM keys k
    LEFT JOIN file_side f ON f.country_code = k.country_code AND f.order_date = k.order_date
    LEFT JOIN api_side  a ON a.country_code = k.country_code AND a.order_date = k.order_date
    LEFT JOIN rejects   r ON r.country_code = k.country_code AND r.order_date = k.order_date
),
calc AS (
    SELECT joined.*,
           file_rows - api_rows                                   AS row_diff,
           file_rows - api_rows - api_rejected_rows               AS unexplained_rows,
           ROUND(file_amount - api_amount, 2)                     AS amount_diff,
           ROUND(file_amount - api_amount - api_rejected_amount, 2) AS unexplained_amount
    FROM joined
)
SELECT country_code,
       order_date,
       file_rows,
       api_rows,
       api_rejected_rows,
       row_diff,
       unexplained_rows,
       ROUND(file_amount, 2)         AS file_amount,
       ROUND(api_amount, 2)          AS api_amount,
       ROUND(api_rejected_amount, 2) AS api_rejected_amount,
       amount_diff,
       unexplained_amount,
       CASE WHEN file_rows = 0 AND api_rows > 0                            THEN 'ONLY_IN_API'
            WHEN api_rows = 0 AND api_rejected_rows = 0                    THEN 'ONLY_IN_FILES'
            WHEN unexplained_rows <> 0 OR ABS(unexplained_amount) >= 0.005 THEN 'MISMATCH'
            WHEN api_rejected_rows > 0                                     THEN 'EXPLAINED_BY_REJECTS'
            ELSE 'MATCH'
       END AS status
FROM calc;
