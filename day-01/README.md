# Day 1: RetailCo ETL (file pipeline)

## Problem
RetailCo stores send daily sales files and a store master file in different formats.
Finance wants one clean, validated dataset every morning. Today the files are copied by hand into Excel.

This is a config-driven Python ETL. It reads the files, validates and cleans them, and writes clean Parquet files, rejected-records files and a small star schema.

The API data (orders and customers from the mock API) is a separate project in `../day-02`. The two pipelines share no code, no folders and no tables.

## Folder structure
```
day-01/
├── config.yaml        folders and settings
├── requirements.txt   Python packages
├── pipeline.py        runs all layers for one date
├── data/              input files
├── ingest/            read the files and save them as CSV
├── validate/          check the rules, split valid and rejected rows
├── transform/         clean, convert types, add city, write Parquet
├── output/clean/      clean sales Parquet: country=<code>/dt=<date>/sales.parquet
├── analytics/         dimension and fact tables
└── tests/             pytest tests
```

## Setup (once)
```
pip3 install -r requirements.txt
```

## How to run
For one date (from inside `day-01`):
```
python3 -m pipeline --date 2026-12-04
```
This runs ingest, validate, transform and analytics for that date.

Or one layer at a time:
```
python3 ingest/ingest.py
python3 validate/validate.py
python3 transform/transform.py
python3 analytics/analytics.py
```

## Tests
```
python3 -m pytest tests -v
```
5 tests: validation, cleaning and the idempotent re-run.

## Layers

### 1. Ingest
- Reads CSV, JSON (nested items are flattened) and Excel.
- Works in chunks of 100 rows and saves a checkpoint after every chunk, so a stopped run continues from the next chunk.
- Checks the columns against one schema (in `ingest/ingest.py`). Rows with a problem go to `ingest/bad_rows/bad_rows.csv`.
- Output: `ingest/ingested_data/`.

### 2. Validate
Rules, checked with SQL:
- order_id, order_date and store_id are not null
- quantity is above 0
- country_code is IN, AE or SA
- store_id exists in the store master
- order_date is not in the future

Output: valid rows in `validate/validated_data/`, rejected rows in `validate/rejected/rejected_rows.csv` (one row can have several reasons).

### 3. Transform
- Trims spaces and makes country_code uppercase.
- Converts order_date to a date, quantity to a whole number, item_price to a number.
- Adds `city_name` from the store master (joined on store_id + country_code).
- A value that cannot be converted goes to `transform/rejected/`.
- Output: the clean sales are saved per country and date: `output/clean/country=<code>/dt=<date>/sales.parquet` (for example `output/clean/country=IN/dt=20261204/sales.parquet`). The clean store master is `transform/output/store_master_clean.parquet`.
- If a date is run again, its country files are replaced. A country that has no rows for that date any more loses its old file.
- Read one country or one date, or all of them: `pd.read_parquet("output/clean")` reads the whole folder, and `country` and `dt` become columns.

### 4. Analytics (star schema)
| Table | Content |
|---|---|
| `dim_store` | one row per store version (valid_from, valid_to, is_current) |
| `dim_item` | one row per item, latest price |
| `dim_order` | one row per order |
| `fact_sales` | sales with store, city, item and total_amount (quantity x price) |

- Files are picked by a watermark, so only new dates are processed.
- A new store adds a row. A changed city closes the old row and adds a new one, so old orders keep the old city.

## Re-running
Running the same date twice does not duplicate data.
- Each layer saves a fingerprint (MD5 of the file content) in its `checkpoint.json`. If the file did not change, the layer skips it.
- If the file changed, the output of that date is replaced, not added again.
- Files are written to a temporary file first and then renamed, so a stopped run does not leave half-written files.

## Run IDs and logs
- Every run has a run ID like `run_20261204_091500`. It is saved as a column in the output files.
- Every layer writes a log file per day in its own `logs/` folder: rows read, rejected and written, and the problem if a run stopped.

## Notes
- The same store_id can appear in more than one country, so stores are matched on store_id + country_code.
- The store master has no date. A changed city is applied from the day the change is seen. A brand-new store is valid from the beginning, so its older orders still find it.
- The order_date format is checked in the transform layer, not in validate.
- Not covered yet: a duplicate order_id check, and one combined file of all rejected rows.
