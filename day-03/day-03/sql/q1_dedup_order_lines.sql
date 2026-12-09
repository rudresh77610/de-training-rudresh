-- Q1. Deduplication: remove duplicate order lines, keep the latest updated_at per order line.
--
-- Approach
--   An order line is one item on one order: (order_id, item_id).
--   ROW_NUMBER() numbers the copies of each order line, newest first, and we keep number 1.
--   Ties (two copies with the same updated_at) are broken by run_id, so the result is always the same.
--   updated_at is the time the row was written (the time inside run_id), see ddl/clean_sales.sql.
--   Why a window function and not GROUP BY ... MAX(updated_at)?
--   GROUP BY would need a second join to get the other columns back, and two copies with the same
--   updated_at would both come back. ROW_NUMBER keeps exactly one row per order line.
-- Runs on PostgreSQL and DuckDB. The table is not changed: this is a read-only query.
-- On the real data it removes 0 rows, because the pipeline already replaces a date when it is run again.
-- cd ~/Desktop/de-training-rudresh/day-03
-- psql -d retailco_database -f day-03/sql/q1_dedup_order_lines.sql

WITH ranked AS (
    SELECT order_id, order_date, quantity, country_code, store_id, city_name,
           item_id, item_type, item_category, item_price, run_id, updated_at,
           ROW_NUMBER() OVER (PARTITION BY order_id, item_id
          ORDER BY updated_at DESC, run_id DESC) AS rn
    FROM clean_sales
)
SELECT order_id, order_date, quantity, country_code, store_id, city_name,
       item_id, item_type, item_category, item_price, run_id, updated_at
FROM ranked
WHERE rn = 1
ORDER BY order_id, item_id;

-- (b) how many duplicate lines were dropped
SELECT COUNT(*) AS rows_in_table,
       COUNT(DISTINCT (order_id || '|' || item_id)) AS order_lines,
       COUNT(*) - COUNT(DISTINCT (order_id || '|' || item_id)) AS duplicate_lines_removed
FROM clean_sales;

-- (c) PostgreSQL only: to really delete the older copies from the table, run this
--     (it compares the row address ctid as the last tie-break):
--   DELETE FROM clean_sales a
--   USING clean_sales b
--   WHERE a.order_id = b.order_id AND a.item_id = b.item_id
--     AND (a.updated_at, a.run_id, a.ctid) < (b.updated_at, b.run_id, b.ctid);
