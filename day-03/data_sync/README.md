# data_sync: keep the input files the same as the API data

`sync_files_with_api.py` reads every order from the mock API and writes the input files of the file pipeline
(`day-01/data/sales_orders_<date>.csv` and `.json`) so both sides hold the same orders.
Nothing in `day-02` is changed. The script only reads from the API.

## Run (the mock API must be running)
```bash
cd ~/Desktop/de-training-rudresh/day-03
python3 data_sync/sync_files_with_api.py               # copy what the API has now
python3 data_sync/sync_files_with_api.py --new-today   # first add today's new orders to the API, then copy
```
At the end it prints: API orders = file rows, and the same amount (quantity x price). If they differ, it stops with a warning.

## How the data is matched
- Order id: `ORD-API-000123` in the API is `ORD-IN-000123` in the files (same number, the country of the order in the id).
- Same order_date, quantity, country_code, store_id, item_id and item_price. item_type and item_category come from `item_catalog.csv` (the API only has item_id).
- One CSV and one JSON per order_date (India goes to the CSV, UAE and Saudi go to the JSON).
- The planted bad orders are in both. In the files they are rejected by validation (quantity not above 0, invalid country_code, wrong date).
  An order with a missing customer is only bad in the API, because the files have no customer.
- An order with a wrong order_date (for example 2026-13-45) goes to today's files.
- Old sales files that are not part of the export are moved to `_to_delete/stale_input_files/` (never deleted).

## After the files are written
```bash
# file pipeline
cd ../day-01
python3 ingest/ingest.py && python3 validate/validate.py && python3 transform/transform.py && python3 analytics/analytics.py
# API pipeline (clear the tables first if they hold old data)
cd ../day-02
python3 ingest/ingest.py && python3 analytics/analytics.py
```

The API creates its dates from the day it starts, so after a restart on a new day its dates move. Run the sync again after every restart.
