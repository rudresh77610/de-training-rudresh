-- Step 30: build stg_sales, the cleaned sales rows.
--   1. file sales: keep the newest copy of every order line (same idea as Q1 of Day 3)
--   2. API orders: bring the customer, the channel and the order status (joined by order number and item)
--   3. business rules: country mapping, channel mapping, amounts in local currency and in USD
--   4. a row that breaks a rule gets a reject_reason and is NOT loaded into the fact

TRUNCATE stg_sales;

INSERT INTO stg_sales (order_id, item_id, order_no, order_date, quantity, country_code, store_id, item_type, item_category,
                       customer_id, channel, order_status, currency_code, unit_price_local, amount_local,
                       usd_per_unit, amount_usd, reject_reason, batch_id, source_file)
WITH latest_file AS (
    SELECT DISTINCT ON (order_id, item_id) *
    FROM stg_clean_sales
    ORDER BY order_id, item_id, src_updated_at DESC NULLS LAST, run_id DESC
),
latest_api AS (
    SELECT DISTINCT ON (split_part(order_id, '-', 3), item_id)
           split_part(order_id, '-', 3) AS order_no, item_id, customer_id, status, channel
    FROM stg_api_orders
    ORDER BY split_part(order_id, '-', 3), item_id, src_updated_at DESC NULLS LAST, run_id DESC
),
joined AS (
    SELECT f.*,
           split_part(f.order_id, '-', 3) AS order_no,
           mc.country_code                AS mapped_country,
           a.customer_id                  AS api_customer_id,
           a.status                       AS api_status,
           NULLIF(TRIM(a.channel), '')    AS raw_channel,
           mch.channel                    AS mapped_channel,
           cr.currency_code               AS currency_code
    FROM latest_file f
    LEFT JOIN map_country mc ON mc.raw_value = UPPER(TRIM(f.country_code))
    LEFT JOIN latest_api a   ON a.order_no = split_part(f.order_id, '-', 3) AND a.item_id = f.item_id
    LEFT JOIN map_channel mch ON mch.raw_value = LOWER(TRIM(a.channel))
    LEFT JOIN country_ref cr ON cr.country_code = mc.country_code
),
priced AS (
    SELECT j.*, r.usd_per_unit
    FROM joined j
    LEFT JOIN LATERAL (
        SELECT x.usd_per_unit FROM currency_rates x
        WHERE x.currency_code = j.currency_code AND x.rate_date <= j.order_date
        ORDER BY x.rate_date DESC LIMIT 1
    ) r ON TRUE
)
SELECT p.order_id, p.item_id, p.order_no, p.order_date, p.quantity, p.mapped_country, p.store_id,
       p.item_type, p.item_category,
       NULLIF(TRIM(p.api_customer_id), ''),
       CASE WHEN p.raw_channel IS NULL THEN 'store' ELSE p.mapped_channel END,
       p.api_status, p.currency_code, p.item_price,
       ROUND(p.quantity * p.item_price, 2),
       p.usd_per_unit,
       ROUND(p.quantity * p.item_price * p.usd_per_unit, 2),
       CASE
           WHEN p.mapped_country IS NULL                                  THEN 'UNMAPPED_COUNTRY'
           WHEN p.raw_channel IS NOT NULL AND p.mapped_channel IS NULL    THEN 'UNMAPPED_CHANNEL'
           WHEN p.quantity IS NULL OR p.quantity <= 0                     THEN 'BAD_QUANTITY'
           WHEN p.item_price IS NULL OR p.item_price < 0                  THEN 'BAD_PRICE'
           WHEN p.store_id IS NULL OR TRIM(p.store_id) = ''               THEN 'MISSING_STORE'
           WHEN p.order_date IS NULL
                OR NOT EXISTS (SELECT 1 FROM dim_date d WHERE d.full_date = p.order_date) THEN 'DATE_OUT_OF_RANGE'
           WHEN p.usd_per_unit IS NULL                                    THEN 'NO_FX_RATE'
       END,
       :'batch_id', 'stg_clean_sales + stg_api_orders'
FROM priced p;
