# day-03 (Day 3)

SQL analytics and reconciliation on top of the two earlier pipelines. `day-01` and `day-02` are only read, never changed.

* PostgreSQL database `retailco_database` gets a copy of: the clean Parquet data (`clean_sales`), the raw source files (`src_file_orders`), the API tables (`orders`, `customers`, `stg_api_rejects`) and the new `currency_rates` and `country_ref`.
* DuckDB reads only `day-01/output/clean` (the Parquet files). No database copy is needed.

## Folders
| Folder | What is inside |
|---|---|
| `ddl/` | table definitions (`currency_rates.sql` is separate, as asked) |
| `data/` | `currency_rates.csv` (daily INR/AED/SAR to USD, 2025 to 2026) and `country_ref.csv` (currency and time zone of each country) |
| `setup/` | `load_postgres.py` (creates and fills the database), `duckdb_setup.sql`, `run_duckdb.py` |
| `views/` | `v_daily_rates`, `v_sales_usd`, `vw_daily_sales_kpi`, `vw_top_products`, `vw_reconciliation`, `vw_reconciliation_mismatches` |
| `day-03/sql/` | one file per question (q1 to q8) and the reconciliation queries, each with an approach comment |
| `tests/` | `run_checks.py`: small planted data with known answers (21 checks) |
| `performance/` | EXPLAIN ANALYZE, the one index, and the results (`results.md`) |
| `data_sync/` | keeps the input files equal to the API data (from the earlier step) |

## How to run (MacBook terminal)
```
cd ~/Desktop/de-training-rudresh/day-03

# 1. the file pipeline must have run (day-01/output/clean exists) and the API ingest must be done
# 2. build the database (needs psql on PATH, and pandas + pyarrow installed)
python3 setup/load_postgres.py

# 3. run any question
psql -d retailco_database -f day-03/sql/q5_mom_revenue_growth_usd.sql
psql -d retailco_database -f day-03/sql/recon_files_vs_api.sql
psql -d retailco_database -f day-03/sql/recon_mismatches.sql

# 4. the same query on DuckDB (Parquet only)
pip3 install duckdb
python3 setup/run_duckdb.py day-03/sql/q5_mom_revenue_growth_usd.sql

# 5. checks and performance
python3 tests/run_checks.py
```

## Which questions run where
* PostgreSQL and DuckDB: Q1, Q3, Q5, Q6, Q7 and the KPI views. They use the same SQL files.
* PostgreSQL only: Q2, Q4, Q8 and the reconciliation, because they need customers and the API tables, which are not in the Parquet files.

## Design notes
* **Time zones.** UAE and Saudi stores report in local time, so `order_date` is the store's LOCAL date. The currency rate is taken from that same local date. In Q6 the "as of" moment is given in UTC and turned into each country's own date (`AT TIME ZONE`), so at 19:00 UTC it is already the next day in India but not yet in the UAE.
* **Missing rates.** A day without a rate uses the latest earlier rate (`v_daily_rates`). A sale with no rate at all gets NULL, never a silent zero.
* **Q1 `updated_at`.** The Parquet files have no `updated_at` column, so it is taken from the `run_id` (`run_YYYYMMDD_HHMMSS`).
* **Reconciliation.** Raw source files vs the API `orders` table, by country and date. Orders that the API pipeline rejected are shown as `EXPLAINED_BY_REJECTS`, so only real differences are `MISMATCH`.

## Honest notes
* The DuckDB side was written and kept portable, but it could not be run where I built it (DuckDB was not installed there). If a DuckDB query fails, send me the error.
* Item prices are the same numbers in every country, so INR revenue looks tiny in USD. That is how the source data is.
* The real data covers only one or two months, so month-over-month growth has few rows.
* Tested here on a real PostgreSQL 16 with test data, not on your own database.
* To add new data: say "generate new data for today", then run `python3 data_sync/sync_files_with_api.py --new-today` (API running), then the file pipeline, the API ingest, and `python3 setup/load_postgres.py` again.



Run these steps in order. Each block starts with cd, so you can paste it as is.

Step 1. Start the API (leave this terminal open)

cd ~/Desktop/de-training-rudresh/day-02
python3 mock_api/app.py

Step 2. Make the files match the API (new terminal)

cd ~/Desktop/de-training-rudresh/day-03
python3 data_sync/sync_files_with_api.py

It should print equal counts and amounts for the API and the files.

Step 3. Run the API pipeline

cd ~/Desktop/de-training-rudresh/day-02
python3 ingest/ingest.py
python3 analytics/analytics.py

Step 4. Run the file pipeline

cd ~/Desktop/de-training-rudresh/day-01
python3 ingest/ingest.py && python3 validate/validate.py && python3 transform/transform.py && python3 analytics/analytics.py

Step 5. Build retailco_database (copies both sides into it)

cd ~/Desktop/de-training-rudresh/day-03
python3 setup/load_postgres.py

It prints the row count of every table at the end.

Step 6. Reconciliation

psql -d retailco_database -f day-03/sql/recon_files_vs_api.sql
psql -d retailco_database -f day-03/sql/recon_mismatches.sql
psql -d retailco_database -f day-03/sql/recon_order_level.sql

Only MATCH and EXPLAINED_BY_REJECTS rows are fine. Any MISMATCH row is a real difference.

Step 7. Everything else

psql -d retailco_database -f day-03/sql/q1_dedup_order_lines.sql
psql -d retailco_database -f day-03/sql/q2_latest_customer_address.sql
psql -d retailco_database -f day-03/sql/q3_top_products_per_country_month.sql
psql -d retailco_database -f day-03/sql/q4_first_last_purchase.sql
psql -d retailco_database -f day-03/sql/q5_mom_revenue_growth_usd.sql
psql -d retailco_database -f day-03/sql/q6_wtd_mtd_ytd_by_store.sql
psql -d retailco_database -f day-03/sql/q7_running_total_moving_avg.sql
psql -d retailco_database -f day-03/sql/q8_customers_never_ordered.sql
psql -d retailco_database -c "SELECT * FROM vw_daily_sales_kpi LIMIT 20;"
psql -d retailco_database -c "SELECT * FROM vw_top_products LIMIT 20;"

Step 8. DuckDB version (Q1, Q3, Q5, Q6, Q7 only)

pip3 install duckdb
python3 setup/run_duckdb.py day-03/sql/q5_mom_revenue_growth_usd.sql

Step 9. Checks and performance (optional)

python3 tests/run_checks.py
psql -d retailco_database -f performance/benchmark_setup.sql
python3 performance/run_benchmark.py
psql -d retailco_database -f performance/selective_query.sql
psql -d retailco_database -f performance/add_index.sql
psql -d retailco_database -f performance/selective_query.sql