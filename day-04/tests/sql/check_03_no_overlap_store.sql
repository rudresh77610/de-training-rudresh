-- Two versions of the same store must never cover the same day (overlap), and there must be no hole between them (gap).
-- The current row must be the one that ends on 9999-12-31.
SELECT a.store_id, a.effective_from, a.effective_to, b.effective_from AS other_from, b.effective_to AS other_to, 'OVERLAP' AS problem
FROM dim_store a
JOIN dim_store b ON a.store_id = b.store_id AND a.store_sk < b.store_sk
                AND a.effective_from < b.effective_to AND b.effective_from < a.effective_to
UNION ALL
SELECT store_id, effective_from, effective_to, next_from, NULL, 'GAP'
FROM (SELECT store_id, effective_from, effective_to,
             LEAD(effective_from) OVER (PARTITION BY store_id ORDER BY effective_from) AS next_from
      FROM dim_store) x
WHERE next_from IS NOT NULL AND next_from <> effective_to
UNION ALL
SELECT store_id, effective_from, effective_to, NULL, NULL, 'CURRENT_FLAG_WRONG'
FROM dim_store
WHERE is_current <> (effective_to = DATE '9999-12-31')
