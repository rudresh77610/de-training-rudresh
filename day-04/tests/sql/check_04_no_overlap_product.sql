-- Same as check 03, for products.
SELECT a.item_id, a.effective_from, a.effective_to, b.effective_from AS other_from, b.effective_to AS other_to, 'OVERLAP' AS problem
FROM dim_product a
JOIN dim_product b ON a.item_id = b.item_id AND a.product_sk < b.product_sk
                  AND a.effective_from < b.effective_to AND b.effective_from < a.effective_to
UNION ALL
SELECT item_id, effective_from, effective_to, next_from, NULL, 'GAP'
FROM (SELECT item_id, effective_from, effective_to,
             LEAD(effective_from) OVER (PARTITION BY item_id ORDER BY effective_from) AS next_from
      FROM dim_product) x
WHERE next_from IS NOT NULL AND next_from <> effective_to
UNION ALL
SELECT item_id, effective_from, effective_to, NULL, NULL, 'CURRENT_FLAG_WRONG'
FROM dim_product
WHERE is_current <> (effective_to = DATE '9999-12-31')
