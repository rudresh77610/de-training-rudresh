-- Step 20: dim_store, SCD Type 2 (manager and region). store_name is Type 1.
-- The change file holds the whole history, so this step can run again and again.
--   a. same store and same effective date twice: the later changed_at wins
--   b. a row that does not change manager or region is not a new version (it only updates the name)
--   c. the FIRST version of a store is valid from 1900-01-01 (so an early late sale still finds a version)
--   d. insert or update the versions (INSERT ... ON CONFLICT). A placeholder made by a late sale is fixed here.
--   e. recompute effective_to and is_current for every store (a late change in the middle splits a version)

WITH one_per_day AS (
    SELECT DISTINCT ON (store_id, effective_from) *
    FROM stg_store_changes
    ORDER BY store_id, effective_from, changed_at DESC
),
newest AS (                                    -- the newest known name and country of each store (Type 1)
    SELECT DISTINCT ON (store_id) store_id, store_name, country_code
    FROM one_per_day
    ORDER BY store_id, effective_from DESC
),
with_previous AS (
    SELECT o.*,
           LAG(manager) OVER w AS previous_manager,
           LAG(region)  OVER w AS previous_region,
           ROW_NUMBER() OVER w AS seq
    FROM one_per_day o
    WINDOW w AS (PARTITION BY store_id ORDER BY effective_from)
),
versions AS (
    SELECT store_id, manager, region, effective_from AS source_effective_from,
           CASE WHEN seq = 1 THEN DATE '1900-01-01' ELSE effective_from END AS effective_from
    FROM with_previous
    WHERE seq = 1 OR manager IS DISTINCT FROM previous_manager OR region IS DISTINCT FROM previous_region
)
INSERT INTO dim_store (store_id, store_name, country_code, manager, region, effective_from, effective_to,
                       is_current, is_inferred, source_effective_from, batch_id, source_file)
SELECT v.store_id, n.store_name, n.country_code, v.manager, v.region, v.effective_from, DATE '9999-12-31',
       false, false, v.source_effective_from, :'batch_id', 'store_master_changes.csv'
FROM versions v
JOIN newest n ON n.store_id = v.store_id
ON CONFLICT (store_id, effective_from) DO UPDATE SET
    store_name = EXCLUDED.store_name, country_code = EXCLUDED.country_code,
    manager = EXCLUDED.manager, region = EXCLUDED.region, is_inferred = false,
    source_effective_from = EXCLUDED.source_effective_from,
    updated_at = now(), batch_id = EXCLUDED.batch_id, source_file = EXCLUDED.source_file
WHERE (dim_store.store_name, dim_store.country_code, dim_store.manager, dim_store.region, dim_store.is_inferred)
      IS DISTINCT FROM (EXCLUDED.store_name, EXCLUDED.country_code, EXCLUDED.manager, EXCLUDED.region, false);

-- Type 1: a new store name is written on every version of the store
UPDATE dim_store d
SET store_name = n.store_name, updated_at = now(), batch_id = :'batch_id'
FROM (SELECT DISTINCT ON (store_id) store_id, store_name
      FROM stg_store_changes ORDER BY store_id, effective_from DESC, changed_at DESC) n
WHERE d.store_id = n.store_id AND d.store_name IS DISTINCT FROM n.store_name;

-- e. effective_to and is_current. Two UPDATE statements, because the database allows only one current row per store:
--    first close the rows that must not be current, then open the one that must be.
UPDATE dim_store d
SET effective_to = x.new_to, is_current = false, updated_at = now(), batch_id = :'batch_id'
FROM (SELECT store_sk, COALESCE(LEAD(effective_from) OVER (PARTITION BY store_id ORDER BY effective_from),
                                DATE '9999-12-31') AS new_to
      FROM dim_store WHERE store_sk <> -1) x
WHERE d.store_sk = x.store_sk
  AND (d.effective_to <> x.new_to OR (d.is_current AND x.new_to <> DATE '9999-12-31'));

UPDATE dim_store
SET is_current = true, updated_at = now(), batch_id = :'batch_id'
WHERE store_sk <> -1 AND effective_to = DATE '9999-12-31' AND NOT is_current;
