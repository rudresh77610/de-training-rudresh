-- Q4. First and last purchase date per customer, and the days between them.
--
-- Approach
--   One GROUP BY customer_id over the API table orders: MIN and MAX of order_date.
--   Date minus date is a whole number of days (on PostgreSQL and on DuckDB).
--   A customer with one order has the same first and last date, so days_between is 0.
--   Customers without any order are not here (see q8). Orders without a customer id cannot exist,
--   because the API pipeline rejects them, the WHERE only protects the query.
-- PostgreSQL only: customer_id exists only in the API pipeline.
SELECT customer_id,
       MIN(order_date)                   AS first_purchase_date,
       MAX(order_date)                   AS last_purchase_date,
       MAX(order_date) - MIN(order_date) AS days_between,
       COUNT(*)                          AS orders
FROM orders
WHERE customer_id IS NOT NULL
  AND order_date IS NOT NULL
GROUP BY customer_id
ORDER BY customer_id;
