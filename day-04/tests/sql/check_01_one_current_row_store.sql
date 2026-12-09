-- Every store must have exactly ONE current row (is_current = true). Rows returned = stores that break the rule.
SELECT store_id, SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_rows
FROM dim_store
GROUP BY store_id
HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1
