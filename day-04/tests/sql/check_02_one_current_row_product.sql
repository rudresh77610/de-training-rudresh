-- Every product must have exactly ONE current row. Rows returned = products that break the rule.
SELECT item_id, SUM(CASE WHEN is_current THEN 1 ELSE 0 END) AS current_rows
FROM dim_product
GROUP BY item_id
HAVING SUM(CASE WHEN is_current THEN 1 ELSE 0 END) <> 1
