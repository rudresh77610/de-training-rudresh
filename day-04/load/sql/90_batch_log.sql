-- Step 90: write the batch row. It is part of the same transaction, so it exists only when everything succeeded.
INSERT INTO etl_batch_log (batch_id, started_at, finished_at, status, stage_rows, rejected_rows, fact_rows, source_file)
SELECT :'batch_id', CAST(:'started_at' AS TIMESTAMP), now(), 'success',
       (SELECT COUNT(*) FROM stg_sales), (SELECT COUNT(*) FROM stg_sales WHERE reject_reason IS NOT NULL),
       (SELECT COUNT(*) FROM fact_sales), 'load/run_load.py'
ON CONFLICT (batch_id) DO UPDATE SET finished_at = now(), status = 'success', error_message = NULL,
    stage_rows = EXCLUDED.stage_rows, rejected_rows = EXCLUDED.rejected_rows, fact_rows = EXCLUDED.fact_rows,
    updated_at = now();
