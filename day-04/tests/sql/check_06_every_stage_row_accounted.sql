-- Every order line in the source must be either in the fact or in the rejects (nothing disappears).
-- stage rows = distinct order lines of stg_clean_sales ; stage rows = good (= fact rows) + rejected.
SELECT 'stage rows <> distinct source lines' AS problem, s.n AS stage_rows, c.n AS source_lines
FROM (SELECT COUNT(*) AS n FROM stg_sales) s,
     (SELECT COUNT(*) AS n FROM (SELECT DISTINCT order_id, item_id FROM stg_clean_sales) d) c
WHERE s.n <> c.n
UNION ALL
SELECT 'good stage rows <> fact rows', g.n, f.n
FROM (SELECT COUNT(*) AS n FROM stg_sales WHERE reject_reason IS NULL) g, (SELECT COUNT(*) AS n FROM fact_sales) f
WHERE g.n <> f.n
