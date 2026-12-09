-- Q8. Customers who never ordered (anti join), written twice: NOT EXISTS and LEFT JOIN ... IS NULL.
-- Both return the same customers. PostgreSQL only: customers and orders are API tables.
-- customers has several rows per customer (one per version), so DISTINCT customer_id is used.
--
-- (a) NOT EXISTS: "keep the customer if there is no order for it".
--     It stops at the first matching order and treats NULL safely. This is the form I prefer.
SELECT DISTINCT c.customer_id
FROM customers c
WHERE NOT EXISTS (SELECT 1 FROM orders o WHERE o.customer_id = c.customer_id)
ORDER BY c.customer_id
LIMIT 5;

-- (b) LEFT JOIN ... IS NULL: join every customer to its orders, keep the ones where no order was found.
--     The test must be on a column that can never be NULL in a real order (the order's primary key order_id).
SELECT DISTINCT c.customer_id
FROM customers c
LEFT JOIN orders o ON o.customer_id = c.customer_id
WHERE o.order_id IS NULL
ORDER BY c.customer_id;
