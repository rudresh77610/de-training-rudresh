-- Q2. Latest record per group: each customer's latest address.
--
-- Approach
--   The table customers keeps every version of a customer (insert-only), so a customer can have
--   several rows. The address is country_code + city_name (the API has no street).
--   ROW_NUMBER() per customer, newest version first, and keep number 1.
--   A newer version can have NO city (the API sometimes sends a record without it), and that would
--   erase a known address. So rows with a city are ranked first, then the newest:
--   we get the latest KNOWN address. Only if a customer never had a city, the newest row is returned.
-- PostgreSQL only: customers exist only in the API pipeline.
WITH ranked AS (
    SELECT customer_id, country_code, city_name, updated_at,
           ROW_NUMBER() OVER (PARTITION BY customer_id
                              ORDER BY CASE WHEN city_name IS NULL THEN 1 ELSE 0 END,
                                       updated_at DESC) AS rn
    FROM customers
)
SELECT customer_id,
       country_code,
       city_name,
       updated_at AS address_updated_at
FROM ranked
WHERE rn = 1
ORDER BY customer_id;
