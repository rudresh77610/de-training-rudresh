-- THE ONE INDEX. Run it on the bench schema to test it, and on the real tables when you want it.
-- Rows of one store in a date range are found directly. INCLUDE puts the other columns the views need
-- into the index, so PostgreSQL does not have to visit the table (index-only scan).
SET search_path TO bench;
CREATE INDEX idx_clean_sales_store_date
    ON clean_sales (store_id, order_date)
    INCLUDE (country_code, quantity, item_price);
VACUUM ANALYZE clean_sales;
