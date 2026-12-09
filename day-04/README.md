# RetailCo Data Warehouse (Day 4)

A PostgreSQL warehouse (`retailco_data_warehouse`) so reports show store and product details **as they were on the order date**, not as they are today.

**Grain of `fact_sales`:** one row is one item line of one order, as sold in one store on one order date.

## Folder
| Folder | What is inside |
|---|---|
| `ddl/` | Table scripts: reference, staging, dimensions, fact and aggregates |
| `load/` | `run_load.py` (the loader) and `sql/` (the load steps, run in order) |
| `data/` | `store_master_changes.csv`, `material_master_changes.csv`, `inventory_snapshot.csv`, the scripts that make them, and `data_change_log.txt` (a line each time they change a file) |
| `logs/` | `dwh_load_log_<date>.txt`: a simple log of every load (made when you run it) |
| `tests/` | SQL checks, scenario test, mutation test |
| `docs/` | Mapping sheet (csv + md), ER diagram (`.dbml` for dbdiagram.io and `.svg`) |
| `analytics/` | The Day 3 MoM and WTD/MTD/YTD queries rebuilt on the star schema, and `compare_day3_vs_star.py` that compares both answers |
| `demo/` | `run_demo.py` for the 2–5 minute demo |

## How to run (Mac)
You need PostgreSQL running, `pandas` and `pyarrow` installed (the file pipeline uses them too), and the Day 3 database `retailco_database` loaded (`python3 setup/load_postgres.py` in the Day 3 folder).

**Where the sales come from:** the clean sales are read directly from the Day 1 clean Parquet files (`../day-01/output/clean/country=*/dt=*/sales.parquet`), not from the raw CSV/JSON files. Use `--parquet-dir` for another folder. The API orders (customer, channel, status), the customers, the country table and the exchange rates still come from `retailco_database`.

```bash
cd ~/Desktop/de-training-rudresh/day-04
python3 data/make_change_files.py      # only if you want to re-create the change files (it overwrites them)
python3 data/make_inventory.py         # adds only the dates that are missing in the stock file
python3 load/run_load.py --batch-id batch_001
python3 load/run_load.py --batch-id batch_001   # same batch again: nothing changes
```

Tests:
```bash
python3 tests/run_sql_checks.py     # 10 checks on the real warehouse
python3 tests/run_scenarios.py      # planted cases on throw-away databases
python3 tests/run_mutations.py      # breaks a copy on purpose; every break must be caught
```
Demo: `python3 demo/run_demo.py` (uses its own database `retailco_dwh_demo`; drop it after with `dropdb retailco_dwh_demo`).

## Compare with Day 3
`analytics/` holds the Day 3 questions (MoM revenue growth, and WTD/MTD/YTD by store) written again on the star schema: `fact_sales` already has the USD amount, and `dim_date` gives the week, month and year start dates, so the `v_sales_usd` and `v_daily_rates` views are not needed.
```bash
python3 analytics/compare_day3_vs_star.py                              # as of 2026-12-07 12:00 UTC
python3 analytics/compare_day3_vs_star.py --as-of "2026-11-20 22:00:00"
```
It runs the Day 3 query on `retailco_database` and the star query on the warehouse, compares every row and number, prints the result and saves `analytics/comparison_result.md`. If the answers differ, the report shows which cells and why (a repeated order line counted twice in Day 3, a sale with no exchange rate, a rejected row).

To add changes, add a row to `store_master_changes.csv` or `material_master_changes.csv` (never edit old rows), then load with a new batch id.

## How the load works
1. Everything runs in **one transaction** (`psql --single-transaction`). If any step fails, everything rolls back, and a `failed` row is written to `etl_batch_log`.
2. Stage tables are emptied and refilled (a full copy of the sources), each row stamped with `batch_id` and `source_file`.
3. Sales are cleaned in `stg_sales`: newest copy of each line, country and channel mapped, local and USD amounts, and a `reject_reason` for bad rows (they are counted, not loaded).
4. Dimensions are loaded (SCD2 for store and product, Type 1 for names, descriptions and customers), then the fact, then the two aggregates.
5. A success row (or a `failed` row) is written to `etl_batch_log`, and a simple text log is written to `logs/`.

**Re-runnable:** every table has a natural key with a unique constraint, and loads use `INSERT ... ON CONFLICT DO UPDATE ... WHERE (old values) IS DISTINCT FROM (new values)`. A second run of the same batch changes no row, not even `updated_at`. The aggregates are rebuilt fully each time.

## Slowly changing dimensions
| Table | Type 2 (new row on change) | Type 1 (overwrite) |
|---|---|---|
| `dim_store` | manager, region | store_name |
| `dim_product` | list_price | description, item_type, item_category |
| `dim_customer` | – | everything (latest version) |

- A version is valid from `effective_from` (included) to `effective_to` (**not** included). The newest version ends on `9999-12-31` and has `is_current = true`.
- The database refuses a second current row (partial unique index) and a bad date range (`CHECK`).
- Two changes on the same day: the later `changed_at` wins.
- The first version starts on **1900-01-01** so a late sale for an early date still finds a row. The date from the file is kept in `source_effective_from`.
- A change that arrives late and lands in the middle of a period splits that period, then the **re-link** step moves the affected fact rows (and the aggregates) to the right version.

## Late-arriving data
- **Late fact:** a sale for a day already loaded is looked up with its *order date*, so it gets the store/product version of that day. The daily aggregate is rebuilt.
- **Late dimension:** if a sale or stock row names a store, product or customer that is not known yet, a **placeholder** is inserted (`is_inferred = true`, name `UNKNOWN`). When the real row arrives it overwrites the placeholder **in place**, so the surrogate key and all linked facts stay valid. Sales with no API order point to the unknown customer `-1`.

## Business rules
- Country: `India`, `IND`, `IN` → `IN` (table `map_country`).
- Channel: `web`, `app`, `online` → `online`; `store`, `pos`, empty → `store`; marketplace names → `marketplace` (table `map_channel`). Anything else is rejected as `UNMAPPED_CHANNEL`.
- Amounts: `amount_local` in the country's currency, and `amount_usd` using the latest rate on or before the order date (no rate → `NO_FX_RATE` reject).

## Aggregates
- `agg_sales_daily_store`: orders, units, local and USD amount per store per day, with the region and manager of that day.
- `agg_inventory_kpi`: per store per day: items tracked, total stock, **out-of-stock count** and **stock cover days** = total stock ÷ average daily units sold in the 7 days before.

## MERGE or INSERT ... ON CONFLICT?
PostgreSQL 16 has `MERGE`, but I used `INSERT ... ON CONFLICT` plus two `UPDATE`s. It works on every PostgreSQL version, and the unique constraint (not my query) is what guarantees no duplicates, even in a re-run.

## What the tests prove
- `tests/sql/check_*.sql` return the rows that **break** a rule (no rows = pass): one current row per store/product, no overlap and no gap in dates, fact totals = stage totals, every stage row is either loaded or rejected, each fact points to the version valid on its order date, aggregates = fact, no duplicates, audit columns filled, inventory KPI recomputed from scratch.
- `run_scenarios.py` checks planted cases with known answers (region move, same-day tie, price change, description fix, new product, late sale, late store/product/customer, late change in the middle, re-run, rollback, business rules, KPI numbers).
- `run_mutations.py` corrupts a copy of the warehouse 10 ways and checks that a test fails each time, so the tests cannot pass by accident.

## Limits
- Staging is a full copy each batch (fine at this size; a big system would load only new rows).
- Aggregates are fully rebuilt, not incrementally updated.
- Stock KPIs use the stock file as given; the 7-day average uses sales from the warehouse.
- The planted change files are made-up test data (deterministic, `data/make_change_files.py`).

## GRAINS
dim_date: One row is one calendar day.

dim_store: One row is one version of one store, valid for a date range.

dim_product: One row is one version of one product, valid for a date range.

dim_customer: One row is one customer, holding their latest details only.

fact_sales: One row is one item line of one order, as sold in one store on one order date.

The two aggregates, in case you are asked:

agg_sales_daily_store: One row is one store on one order date.

agg_inventory_kpi: One row is one store on one stock snapshot date.