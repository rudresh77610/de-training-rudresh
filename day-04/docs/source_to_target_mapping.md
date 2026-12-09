# Source-to-target mapping

**Fact grain:** One row in `fact_sales` is one item line of one order, as sold in one store on one order date.

| Source | Source column | Target table | Target column | Rule |
|---|---|---|---|---|
| clean_sales + orders | order_id | fact_sales | order_id | Copy. Newest copy of the line wins (latest updated_at, then run_id). |
| day-01/output/clean/country=*/dt=*/sales.parquet | all columns | stg_clean_sales | all columns | Read with pandas (Day 1 clean Parquet). Written time = time inside run_id (run_YYYYMMDD_HHMMSS). Rows named clean_sales below are these rows. |
| clean_sales | item_id | fact_sales | item_id | Copy. |
| clean_sales | order_date | fact_sales | order_date, date_sk | Copy; date_sk = YYYYMMDD of order_date (dim_date). Date outside dim_date range -> DATE_OUT_OF_RANGE reject. |
| clean_sales | store_id | fact_sales | store_sk | As-of lookup: dim_store row where store_id matches AND order_date >= effective_from AND order_date < effective_to. |
| clean_sales | item_id | fact_sales | product_sk | As-of lookup: dim_product row valid on order_date. |
| orders (API) via order number | customer_id | fact_sales | customer_sk | Join file line to API order by order number + item_id; lookup dim_customer by customer_id. No API order -> unknown member (-1). |
| clean_sales | quantity | fact_sales | quantity | Copy. quantity <= 0 or NULL -> BAD_QUANTITY reject. |
| clean_sales | item_price | fact_sales | unit_price_local | Copy (price actually charged). <= 0 or NULL -> BAD_PRICE reject. |
| clean_sales | quantity * item_price | fact_sales | amount_local | quantity x unit_price_local, in the country's local currency. |
| country_ref | currency_code | fact_sales | currency_code | Currency of the sale's country (IN=INR, AE=AED, SA=SAR). |
| currency_rates | usd_per_unit | fact_sales | usd_per_unit | Latest rate on or before order_date. None -> NO_FX_RATE reject. |
| derived | amount_local * usd_per_unit | fact_sales | amount_usd | Rounded to 2 decimals. |
| clean_sales | country_code | fact_sales | country_code | Business rule: India / IND / IN -> IN (map_country). Unknown -> UNMAPPED_COUNTRY reject. |
| orders (API) | channel | fact_sales | channel | Business rule (map_channel): web, app, online -> online; store, pos, NULL -> store; marketplace names -> marketplace. Unknown -> UNMAPPED_CHANNEL reject. |
| orders (API) | status | fact_sales | order_status | Copy. |
| batch | batch id | every table | batch_id | The id passed to run_load.py (--batch-id). |
| batch | source name | every table | source_file | Name of the source table or file the row came from. |
| system | now() | every table | created_at / updated_at | created_at set on insert. updated_at changes only when a value really changed (so a re-run changes nothing). |
| store_master_changes.csv | store_id | dim_store | store_id | Natural key. |
| store_master_changes.csv | store_name | dim_store | store_name | SCD1: overwritten in all versions. |
| store_master_changes.csv | country_code | dim_store | country_code | Mapped with map_country. |
| store_master_changes.csv | manager | dim_store | manager | SCD2: change -> close old row, insert new row. |
| store_master_changes.csv | region | dim_store | region | SCD2: change -> close old row, insert new row. |
| store_master_changes.csv | effective_from | dim_store | effective_from | First version is set to 1900-01-01 (so late sales for early dates still find a row); source date kept in source_effective_from. |
| derived | next version's effective_from | dim_store | effective_to | 9999-12-31 for the newest version. |
| derived | effective_to = 9999-12-31 | dim_store | is_current | true only for the newest version. |
| derived | sale or stock seen before store | dim_store | is_inferred | Placeholder row (manager/region = UNKNOWN); overwritten in place when the real row arrives. |
| store_master_changes.csv | changed_at | dim_store | - | Used only to pick the winner when two changes have the same effective_from (later changed_at wins). |
| material_master_changes.csv | item_id | dim_product | item_id | Natural key. |
| material_master_changes.csv | description | dim_product | description | SCD1: fix applied to every version. |
| material_master_changes.csv | item_type / item_category | dim_product | item_type / item_category | SCD1. |
| material_master_changes.csv | list_price | dim_product | list_price | SCD2: price change -> new version. |
| material_master_changes.csv | effective_from | dim_product | effective_from / effective_to / is_current | Same rules as dim_store. |
| customers (API, all versions) | customer_id | dim_customer | customer_id | Natural key. |
| customers (API) | name, email, phone, country_code, city_name, signup_date | dim_customer | same names | SCD1: newest version (latest updated_at) overwrites. |
| derived | order seen before customer | dim_customer | is_inferred | Placeholder (UNKNOWN), overwritten in place later. |
| generated | calendar 2025-2027 | dim_date | date_sk, full_date, day/week/month/quarter/year, is_weekend, week_start, month_start, year_start | Generated by generate_series. week_start = Monday of the ISO week; month_start = 1st of the month; year_start = 1 January (used by WTD / MTD / YTD). |
| fact_sales + dim_store | order_date, store_sk | agg_sales_daily_store | order_date, store_sk, store_id, country_code, region, manager | Group by day and store version; region/manager are those valid that day. |
| fact_sales | order_id, quantity, amount_* | agg_sales_daily_store | orders, units, amount_local, amount_usd | count distinct order_id, sum(quantity), sum(amount_local), sum(amount_usd). Rebuilt fully each batch. |
| inventory_snapshot.csv | on_hand_qty | agg_inventory_kpi | items_tracked, total_on_hand, out_of_stock_items | count of items, sum of stock, count of items with stock = 0 (per store per day). |
| fact_sales | quantity | agg_inventory_kpi | avg_daily_units_7d | units sold in the 7 days before snapshot_date / 7. |
| derived | total_on_hand / avg_daily_units_7d | agg_inventory_kpi | stock_cover_days | NULL when there were no sales. |
