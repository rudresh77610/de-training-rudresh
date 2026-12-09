-- Step 21: dim_product. SCD Type 2 on list_price (a price change = a new version).
-- Type 1 on description, item_type and item_category: the newest values are written on every version.
-- A new product is just an item that appears in the file for the first time.

WITH one_per_day AS (
    SELECT DISTINCT ON (item_id, effective_from) *
    FROM stg_material_changes
    ORDER BY item_id, effective_from, changed_at DESC
),
newest AS (                                    -- the newest description, type and category of each item (Type 1)
    SELECT DISTINCT ON (item_id) item_id, description, item_type, item_category
    FROM one_per_day
    ORDER BY item_id, effective_from DESC
),
with_previous AS (
    SELECT o.*,
           LAG(list_price) OVER w AS previous_price,
           ROW_NUMBER() OVER w AS seq
    FROM one_per_day o
    WINDOW w AS (PARTITION BY item_id ORDER BY effective_from)
),
versions AS (
    SELECT item_id, list_price, effective_from AS source_effective_from,
           CASE WHEN seq = 1 THEN DATE '1900-01-01' ELSE effective_from END AS effective_from
    FROM with_previous
    WHERE seq = 1 OR list_price IS DISTINCT FROM previous_price
)
INSERT INTO dim_product (item_id, description, item_type, item_category, list_price, effective_from, effective_to,
                         is_current, is_inferred, source_effective_from, batch_id, source_file)
SELECT v.item_id, n.description, n.item_type, n.item_category, v.list_price, v.effective_from, DATE '9999-12-31',
       false, false, v.source_effective_from, :'batch_id', 'material_master_changes.csv'
FROM versions v
JOIN newest n ON n.item_id = v.item_id
ON CONFLICT (item_id, effective_from) DO UPDATE SET
    description = EXCLUDED.description, item_type = EXCLUDED.item_type, item_category = EXCLUDED.item_category,
    list_price = EXCLUDED.list_price, is_inferred = false, source_effective_from = EXCLUDED.source_effective_from,
    updated_at = now(), batch_id = EXCLUDED.batch_id, source_file = EXCLUDED.source_file
WHERE (dim_product.description, dim_product.item_type, dim_product.item_category, dim_product.list_price, dim_product.is_inferred)
      IS DISTINCT FROM (EXCLUDED.description, EXCLUDED.item_type, EXCLUDED.item_category, EXCLUDED.list_price, false);

-- Type 1: a description fix is written on every version of the item
UPDATE dim_product d
SET description = n.description, item_type = n.item_type, item_category = n.item_category,
    updated_at = now(), batch_id = :'batch_id'
FROM (SELECT DISTINCT ON (item_id) item_id, description, item_type, item_category
      FROM stg_material_changes ORDER BY item_id, effective_from DESC, changed_at DESC) n
WHERE d.item_id = n.item_id
  AND (d.description, d.item_type, d.item_category) IS DISTINCT FROM (n.description, n.item_type, n.item_category);

UPDATE dim_product d
SET effective_to = x.new_to, is_current = false, updated_at = now(), batch_id = :'batch_id'
FROM (SELECT product_sk, COALESCE(LEAD(effective_from) OVER (PARTITION BY item_id ORDER BY effective_from),
                                  DATE '9999-12-31') AS new_to
      FROM dim_product WHERE product_sk <> -1) x
WHERE d.product_sk = x.product_sk
  AND (d.effective_to <> x.new_to OR (d.is_current AND x.new_to <> DATE '9999-12-31'));

UPDATE dim_product
SET is_current = true, updated_at = now(), batch_id = :'batch_id'
WHERE product_sk <> -1 AND effective_to = DATE '9999-12-31' AND NOT is_current;
