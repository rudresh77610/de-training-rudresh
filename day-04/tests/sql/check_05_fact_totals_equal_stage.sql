-- The fact totals must equal the stage totals (good rows only). Rows returned = a measure that differs.
WITH stage AS (
    SELECT COUNT(*) AS n, COALESCE(SUM(quantity), 0) AS qty, COALESCE(SUM(amount_local), 0) AS local_amount,
           COALESCE(SUM(amount_usd), 0) AS usd_amount
    FROM stg_sales WHERE reject_reason IS NULL
),
fact AS (
    SELECT COUNT(*) AS n, COALESCE(SUM(quantity), 0) AS qty, COALESCE(SUM(amount_local), 0) AS local_amount,
           COALESCE(SUM(amount_usd), 0) AS usd_amount
    FROM fact_sales
)
SELECT 'rows' AS measure, stage.n AS stage_total, fact.n AS fact_total FROM stage, fact WHERE stage.n <> fact.n
UNION ALL SELECT 'quantity', stage.qty, fact.qty FROM stage, fact WHERE stage.qty <> fact.qty
UNION ALL SELECT 'amount_local', stage.local_amount, fact.local_amount FROM stage, fact WHERE stage.local_amount <> fact.local_amount
UNION ALL SELECT 'amount_usd', stage.usd_amount, fact.usd_amount FROM stage, fact WHERE stage.usd_amount <> fact.usd_amount
