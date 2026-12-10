# day-05: Bronze → Silver → Gold pipeline (PySpark + Delta Lake + MinIO)

A small data lake for a retail company. Raw files go through three layers and end as business tables.
Runs on one Mac in Spark local mode. Delta tables are stored in MinIO (or a local folder).

```
raw files  →  BRONZE (as-is)  →  SILVER (clean)  →  GOLD (business tables)
```

## The data
Made by `generate_retail_data.py` for 1 Sep – 30 Nov 2026.

| Source | Format | Size |
|---|---|---|
| India orders (flat, one row per order line, 33 columns) | CSV | 2,000,000 orders |
| UAE + Saudi orders (nested `items` list) | JSON | 3,000,000 orders (Saudi = 70%) |
| Stores, products, exchange rates (both sources), customers, countries (Gulf) | CSV / JSON | small |

## Layers

**Bronze** (`bronze/bronze_ingest.py`): copies raw files into Delta tables as they are.
Explicit schema (no `inferSchema`). Adds `ingest_ts`, `source_file`, `batch_id`. Bad lines stay in `_corrupt_record`.
Every run appends, so the same file loaded twice gives duplicate rows in Bronze.

**Silver** (`silver/`): clean and conform.
- `silver_masters.py` → `exchange_rate`, `dim_country`, `dim_store`, `dim_product`, `dim_customer`
- `silver_orders.py` → `order_lines`: one wide table, all 33 India columns for both sources, plus `order_month`, `source_system` and audit columns
- Steps: trim text, standardise country codes (`UAE` → `AE`), cast types, explode the nested JSON items (`posexplode_outer`), remove duplicates with `row_number()` (latest record wins), add USD amounts
- Bad rows go to the `silver_rejects` table with a reason
- Saved with Delta `MERGE INTO`, so running a batch again updates rows and does not duplicate them

**Gold** (`gold/gold_build.py`): business tables, rebuilt from Silver every run.
Only `completed` and `shipped` orders count as sales (`SALES_STATUS`, change it if your business differs).

| Table | What it holds |
|---|---|
| `daily_sales` | orders, units, USD revenue per day, country, store and product category |
| `customer_lifetime_value` | total USD spent per customer, first/last order, average order value |
| `top10_products_by_country` | the 10 best products per country by USD revenue |

## Partitions and small files
| Table | Partition | Why |
|---|---|---|
| Silver `order_lines` | `order_month` | 3 values, big partitions, queries filter by date range. Not by day (too many tiny folders), not by country (3 uneven values), not by customer (millions of values). |
| Gold `daily_sales` | `sales_month` | same reasons |
| masters, rejects, other Gold tables | none | small tables, partitions would only make tiny files |

Few files: `repartition` by the partition column before writing, `coalesce(1)` for small tables, and Delta `OPTIMIZE` after each MERGE.

## Schema drift
If a later file has a new column (example: `promo_code` on day 3), Bronze adds it with `mergeSchema` and prints a `DRIFT` line.
Old rows get `null`. A column missing from a file is loaded as `null`. Silver and Gold pick columns by name, so they do not change.
Try it: `python3 make_day3_data.py`, then `python3 -m bronze.bronze_ingest day3 india_orders`.

## Setup (once)
```
python3 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```
Start MinIO in another terminal, then create the bucket:
```
~/go/bin/minio server <a data folder>
python3 minio_tools.py create
```
To skip MinIO and write to `day-05/lakehouse` instead: `export PIPELINE_STORAGE=local`.
Settings are in `config.py`.

## Run order
```
python3 generate_retail_data.py              # make the raw files in output/
python3 -m bronze.bronze_ingest              # Bronze (all 10 tables)
python3 -m silver.silver_masters             # Silver masters first
python3 -m silver.silver_orders              # then Silver orders
python3 -m gold.gold_build                   # Gold
```
If Silver `order_lines` was built with an older set of columns, delete it first: `python3 minio_tools.py delete silver/order_lines`.

## Look at the results
```
python3 minio_tools.py list                                  # files in MinIO
python3 view_table.py silver/order_lines 5                   # schema, counts, rows
python3 query.py "SELECT * FROM gold_top10_products_by_country WHERE country_code = 'SA' ORDER BY rank"
python3 -m gold.gold_compare                                 # same Gold logic in DataFrame API and Spark SQL, checks they match
```
SQL table names: Bronze = plain names (`india_orders`), Silver = `silver_` prefix, Gold = `gold_` prefix.

## Files
```
config.py              settings (storage, paths, MinIO keys)
spark_session.py       builds the Spark session with Delta and MinIO settings
lake_utils.py          shared helpers: trim, country fix, dedupe, rejects, MERGE, compaction
generate_retail_data.py, make_day3_data.py    make the input files
bronze/bronze_ingest.py
silver/silver_masters.py, silver/silver_orders.py
gold/gold_build.py, gold/gold_compare.py
minio_tools.py, view_table.py, query.py       helper tools
```

## Rules followed
- No Python UDFs. Only built-in Spark functions.
- No `inferSchema` in Bronze.
- Re-running Silver or Gold does not create duplicates.
