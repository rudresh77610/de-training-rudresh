# RetailCo dbt project (DuckDB)

The RetailCo sales data (India CSV + UAE/Saudi JSON from `day-05/output`) as a dbt project on DuckDB.

## 1. Layout and naming

```
models/
  staging/        stg_   one model per source table; rename columns and fix types only
  intermediate/   int_   joins and business rules between staging and marts
  marts/          fct_   facts (events, one row per order line)
                  dim_   dimensions (stores, products, customers)
seeds/            small CSV lookup files (country and channel mapping)
snapshots/        history tracking (store SCD Type 2)
macros/           reusable SQL (currency conversion)
tests/            singular tests; tests/generic holds custom generic tests
```

| Layer | Prefix | Rule | Models |
| --- | --- | --- | --- |
| Staging | `stg_` | Reads from `source()` (and the seeds with `ref()`). No joins between sources. | `stg_india_orders`, `stg_gulf_orders`, `stg_stores`, `stg_products`, `stg_customers`, `stg_exchange_rates`, `stg_countries` |
| Intermediate | `int_` | Reads only from `ref()` of staging or intermediate | `int_order_lines_unioned`, `int_order_lines_usd` |
| Marts | `fct_`, `dim_` | Reads from `ref()` of intermediate or staging. This is what people query. | `dim_store`, `dim_product`, `dim_customer`, `fct_sales`, `fct_daily_sales` |

Other rules: model names are lower case with underscores; one model per file, and the file name is the model name; keys are named `<thing>_id`; staging never reads from marts.

## How to run (fresh clone)
You need Python 3.12 and the Day 5 data. Do the steps in order.

**1. Make the Day 5 data** (about 3 GB; skip if `day-05/output` already has the files). The Day 5 venv needs Python 3.12 too.
```
cd day-05
python3.12 -m venv venv && source venv/bin/activate && pip install -r requirements.txt
python3 generate_retail_data.py
```

**2. Set up and build the dbt project**
```
cd ../day-07/retailco_dbt
bash setup.sh
```
`setup.sh` makes the venv, installs `requirements.txt` (dbt-core 1.9 and dbt-duckdb 1.9), converts the JSON files to JSON Lines (`prepare_jsonl.py`), then runs `dbt debug`, `dbt run-operation load_raw`, `dbt seed` and `dbt build`. Expect `PASS=102` at the end.

**Or step by step**
```
python3.12 -m venv venv
source venv/bin/activate
pip install -r requirements.txt
python3 prepare_jsonl.py          # order.json etc. -> order.jsonl etc. (once)
dbt debug
dbt run-operation load_raw        # raw files -> DuckDB schema raw
dbt seed
dbt build                         # models, snapshot and tests
dbt docs generate && dbt docs serve --port 8081
```
Run `dbt` from this folder, because `profiles.yml` is here. Use dbt-core 1.9: dbt-core 2.x needs a download from GitHub that some networks block.

## 2. Sources, freshness and seeds

**Raw load.** `macros/load_raw.sql` loads the 10 raw files from `day-05/output` into the DuckDB schema `raw`, one table per file, as is (CSV columns stay text). The folder is set in one place, the variable `raw_data_dir` in `dbt_project.yml`.
The JSON files are read as JSON Lines (`*.jsonl`, one record per line). DuckDB failed on the big `order.json` array, so each `*.json` was converted once to a `*.jsonl` next to it (same content, no commas at the start of the lines). The original `*.json` files are unchanged.
```
dbt run-operation load_raw
```

**Sources.** `models/staging/_sources.yml` declares the source `raw` with its 10 tables.

| Table | Freshness check | Why |
| --- | --- | --- |
| `india_orders`, `gulf_orders` | yes, on `order_date` | new orders keep arriving |
| `india_exchange_rates`, `gulf_exchange_rates` | yes, on `rate_date` | a new rate arrives every day |
| stores, products, customers, countries | no (`freshness: null`) | master data changes rarely |

The files have no load time, so freshness uses the business date of the newest row. The data runs to 30 Nov 2026. The thresholds are warn after 30 days and error after 90 days, so the check passes until about 30 Dec 2026. Move them (or the data) when you want to show a warning.
```
dbt source freshness
```

**Seeds.** `seeds/country_map.csv` turns every country spelling (IN, IND, India, UAE, KSA, SAUDI, ...) into the standard `country_code`. `seeds/channel_map.csv` gives each channel a display name and a group (digital or physical). The staging models join to them with `ref()`.
```
dbt seed
```

## 3. ref() and source() everywhere

No model contains a table name. Raw tables are read with `source('raw', '<table>')` and every other model or seed with `ref('<name>')`, so dbt knows the order of the models and draws the lineage. The folder of the raw files is a variable, and the raw schema is declared once in `_sources.yml`.

```
source() -> stg_* -> int_* -> dim_* / fct_*
seeds (country_map, channel_map) are read with ref() in the two order staging models
```

| Layer | Models |
| --- | --- |
| Staging | `stg_india_orders`, `stg_gulf_orders` (one row per order line), `stg_stores`, `stg_products`, `stg_customers`, `stg_exchange_rates`, `stg_countries` |
| Intermediate | `int_order_lines_unioned` (India and Gulf together), `int_order_lines_usd` (adds currency, rate and USD total) |
| Marts | `dim_store`, `dim_product`, `dim_customer`, `fct_sales`, `fct_daily_sales` |

Check for hard-coded names:
```
grep -rnE "(from|join) +(raw|main)[.\"]" models
```
It should print nothing.

## 4. Materializations

The default of each layer is set in `dbt_project.yml`. One model overrides it with `{{ config(...) }}` in its own file.

| Model | Materialization | Why |
| --- | --- | --- |
| `stg_*` (7 models) | `view` | Staging only renames and casts. A view costs no storage and always shows the latest raw data. Each staging model is read by one model downstream. |
| `int_order_lines_unioned` | `ephemeral` | It is only a `union all`, read by one model. dbt puts it inside `int_order_lines_usd` as a CTE, so no object is created. Trade-off: you cannot query it or test it directly. |
| `int_order_lines_usd` | `view` | The join with country and rate. It is read only by `fct_sales`, which stores the result, so a stored copy would be a second copy of 10 million rows. A view still lets you query this step while debugging. |
| `dim_store`, `dim_product`, `dim_customer` | `table` | Small, read by many queries and joins. A table is fast and stable; they are rebuilt in seconds. |
| `fct_daily_sales` | `table` | Small summary read by dashboards. It is rebuilt from `fct_sales` on every run, which is cheap. |
| `fct_sales` | `incremental` | The biggest model, about 10 million order lines. Rebuilding it in full on every run wastes time, so only new and late rows are loaded. |

Why not make everything a table? It wastes storage and build time, and a stored copy can go stale between runs. Why not make everything a view? A view recomputes its whole chain on every query, which is too slow for the fact table and the dimensions.

Check the choices:
```
dbt ls --select config.materialized:view
dbt ls --select config.materialized:ephemeral
dbt ls --select config.materialized:table
```

## 5. Incremental `fct_sales`

`fct_sales` is incremental: a normal run loads only the newest days, not all 10 million lines.

| Setting | Value | Why |
| --- | --- | --- |
| `unique_key` | `sale_id` (order_id + line_no) | The same line can arrive twice (late or corrected). The key tells dbt which row to replace. |
| `incremental_strategy` | `delete+insert` | In the lookback window dbt deletes the rows with the same `sale_id` and inserts the new version. Late rows are added, corrected rows are replaced, and there are no duplicates. |
| Lookback | `lookback_days: 3` in `dbt_project.yml` | Each run starts 3 days before the newest `order_date` already in the table, not after it. A row that arrives up to 3 days late is still picked up. |
| `on_schema_change` | `fail` | If a column is added or changed in the source, the run stops and you decide. It does not silently change the table. |

How the filter works (only on incremental runs):
```
where order_date >= (max order_date in fct_sales) - 3 days
```

**Limits.** The raw files have no load time, so lateness is measured with the business date `order_date`. A row that is more than 3 days late is missed by a normal run. Fix it with a backfill: `dbt run -s fct_sales --full-refresh`. Change `lookback_days` if late data is common: a longer window is safer and slower.

**Test it with late rows** (the script changes the raw tables only; `dbt run-operation load_raw` resets them):
```
dbt run -s fct_sales --full-refresh          # first load: all lines

python - <<'PY'
import duckdb
con = duckdb.connect('retailco.duckdb')
# a late NEW line, 2 days before the newest date (inside the window)
con.sql("""insert into raw.india_orders
  select * replace ('O_LATE_1' as order_id, '2026-11-28' as order_date)
  from raw.india_orders where order_date = '2026-11-30' limit 1""")
# a very late NEW line, 10 days before the newest date (outside the window)
con.sql("""insert into raw.india_orders
  select * replace ('O_LATE_OLD' as order_id, '2026-11-20' as order_date)
  from raw.india_orders where order_date = '2026-11-30' limit 1""")
# a CORRECTION of an existing line (quantity becomes 99)
con.sql("""update raw.india_orders
  set quantity = '99', line_total_local = cast(99 * cast(item_price as double) as varchar)
  where order_id = (select min(order_id) from raw.india_orders where order_date = '2026-11-29')
    and line_no = '1'""")
PY

dbt run -s fct_sales                         # incremental run
```
Then check:
```
python -c "
import duckdb
con = duckdb.connect('retailco.duckdb', read_only=True)
con.sql(\"select order_id, order_date, quantity from main_marts.fct_sales where order_id in ('O_LATE_1','O_LATE_OLD') or quantity = 99\").show()
con.sql('select count(*), count(distinct sale_id) from main_marts.fct_sales').show()
"
```
Expected: `O_LATE_1` is there (late, inside the window), the corrected line shows quantity 99, `O_LATE_OLD` is missing (outside the window), and the two counts are equal (no duplicates). Then `dbt run -s fct_sales --full-refresh` loads `O_LATE_OLD` too.

## 6. Store history with a dbt snapshot (SCD Type 2)

`snapshots/store_snapshot.sql` keeps the history of every store. `models/marts/dim_store_history.sql` turns it into a dimension (`valid_from`, `valid_to`, `is_current`). `dim_store` stays as it is: one row per store, the current state.

How it works: the snapshot reads `stg_stores` and compares it with its last copy by `store_id`. If a store row has a newer `effective_from` (the `timestamp` strategy, with `updated_at` = `effective_from`), dbt closes the old version (`dbt_valid_to` is filled) and adds a new one. The version dates are therefore the business dates, as in Day 4.
```
dbt snapshot
dbt run -s dim_store_history
```

**Test it** (it changes the raw table only; `dbt run-operation load_raw` resets it):
```
dbt snapshot                                   # first run: one version per store

python - <<'PY'
import duckdb
con = duckdb.connect('retailco.duckdb')
con.sql("""update raw.india_stores
  set manager = 'Aarav Sharma', region = 'APAC-West', effective_from = '2026-11-01'
  where store_id = 'S0001'""")
PY

dbt snapshot                                   # second run: S0001 gets a second version
dbt run -s dim_store_history

python -c "
import duckdb
con = duckdb.connect('retailco.duckdb', read_only=True)
con.sql(\"select store_id, manager, region, valid_from, valid_to, is_current from main_marts.dim_store_history where store_id = 'S0001' order by valid_from\").show()
"
```
Expected: two rows for `S0001`. The old one has `valid_to` = 2026-11-01 and `is_current` false; the new one has `valid_to` = 9999-12-31 and `is_current` true.

Which version did a sale use? Join on the order date:
```
select f.order_id, f.order_date, h.manager, h.region
from main_marts.fct_sales f
join main_marts.dim_store_history h
  on f.store_id = h.store_id and f.order_date >= h.valid_from and f.order_date < h.valid_to
where f.store_id = 'S0001'
```

### dbt snapshot compared with the Day 4 hand-written SCD 2

| Point | Day 4 (`20_dim_store.sql`, Postgres) | dbt snapshot |
| --- | --- | --- |
| Code | About 60 lines of SQL, the table DDL and a unique index | One snapshot file of about 10 lines, plus a 10-line model |
| Where history comes from | The change file holds the full history, so every change is loaded | The snapshot only sees the state at the time it runs. Two changes between two runs: only the last one is seen. |
| Version dates | `effective_from` and `effective_to` (business dates), end date 9999-12-31 | `dbt_valid_from` and `dbt_valid_to` (from `updated_at`, here the business date); the end is `null`, and `dim_store_history` turns it into 9999-12-31 |
| Current flag | `is_current` column; the database allows only one current row per store | No column. `dbt_valid_to is null` means current. Nothing in the database stops two current rows, so a test is needed (item 7). |
| Surrogate key | `store_sk`, a serial number | `dbt_scd_id`, a hash of the key and the time |
| What creates a version | A change of manager or region only. A name change is Type 1: the name is overwritten in all versions. | Any row with a newer `effective_from`. Old versions keep the old name; there is no Type 1 overwrite. |
| Late change (an old date arriving late) | Handled: the versions are split and the dates recalculated | Not handled: a change with an older date than the snapshot already holds is ignored |
| First version | Valid from 1900-01-01, so an early late sale still finds a store | Valid from its own `effective_from` |
| Placeholder store (a sale arrives first) | `is_inferred` row, repaired when the real row arrives | Not supported |
| Audit columns | `batch_id`, `source_file`, `created_at`, `updated_at` | `dbt_updated_at` only |
| Rerun | Safe | Safe: the same data adds no new version |

**In short:** dbt gives you SCD 2 with very little code, and it fits a source that shows only the current state. The Day 4 version is longer, but it handles late changes, inferred stores and audit columns, which the snapshot does not.

## 7. Tests

| Kind | Where | What |
| --- | --- | --- |
| `not_null`, `unique` | `_staging.yml`, `_marts.yml`, `_intermediate.yml` | On every key: `store_id`, `item_id`, `customer_id`, `sale_id`, the order keys and the version key |
| `accepted_values` | the same files | `channel` (online, in_store, mobile_app), `status` (completed, shipped, cancelled, returned), `country_code` (IN, AE, SA), `currency_code` (INR, AED, SAR). The lists come from the real data. |
| `relationships` | `_marts.yml` | `fct_sales.store_id` -> `dim_store`, `item_id` -> `dim_product`, `customer_id` -> `dim_customer`; `dim_store_history.store_id` -> `dim_store` |
| Custom generic test | `tests/generic/non_negative.sql` | An amount must be >= 0. Used on prices, line totals and rates. |
| Singular test | `tests/assert_staging_total_equals_gold_total.sql` | Per country: staging total = `fct_sales` total (local currency), and `fct_sales` USD total = `fct_daily_sales` total. It catches lines lost or doubled by a join, and late rows the incremental run missed. |
| Singular test | `tests/assert_one_current_row_per_store.sql` | Each store has exactly one current version in the history (the snapshot does not enforce it). |
| Unit test | `models/intermediate/_intermediate.yml` (`test_usd_conversion`) | Fixtures for four order lines test the currency conversion in `int_order_lines_usd`: two currencies, two dates, rounding to 2 decimals, and a date with no rate (the USD amount stays empty). It does not read the real data. |

```
dbt test                          # all tests
dbt test --select test_type:unit  # only the unit test
dbt test --select test_type:generic
dbt test --select test_type:singular
```
A test that fails shows the number of bad rows. `dbt build` runs the models and their tests together and skips what depends on a failed test.

## 8. Model contract on `fct_sales`

`fct_sales` has an enforced contract (`_marts.yml`): `config: contract: enforced: true`, and every column has a `data_type`.

| Column | Type | Column | Type |
| --- | --- | --- | --- |
| `sale_id` | varchar | `channel_group` | varchar |
| `order_id` | varchar | `status` | varchar |
| `line_no` | integer | `quantity` | integer |
| `order_date` | date | `item_price` | double |
| `store_id` | varchar | `line_total_local` | double |
| `item_id` | varchar | `currency_code` | varchar |
| `customer_id` | varchar | `usd_per_unit` | double |
| `country_code` | varchar | `line_total_usd` | double |
| `channel` | varchar | `source_system` | varchar |

What the contract does: before the table is built, dbt compares the model's columns with the list. If a column is missing, extra or has a different type, the run stops with an error and the table is not touched. Together with `on_schema_change='fail'` (item 5), a change in the source can no longer change `fct_sales` silently. The model casts the number and date columns itself (`cast(... as integer)`), so the types do not depend on how the source files are read. The unit test and the other models are not affected.

Because the types changed (`line_no` was a bigint before), rebuild the table once:
```
dbt run -s fct_sales --full-refresh
dbt test -s fct_sales
```

**See the contract fail:** in `_marts.yml` change the `data_type` of `quantity` from `integer` to `varchar`, then run `dbt run -s fct_sales`. The run stops with a contract error that names the column. Change it back afterwards.

Not used: contract `constraints` (for example `not_null` inside the table). The same rules are tested by `dbt test`, and DuckDB support for them depends on the adapter version.

## 9. Currency conversion macro

`macros/to_usd.sql` holds the conversion in one place:
```
{{ to_usd('line_total_local', 'usd_per_unit') }}      ->  round(line_total_local * usd_per_unit, 2)
```
If the rate is null, the result is null (a date without a rate gives no USD amount). The macro is used in two models:

| Model | Use |
| --- | --- |
| `int_order_lines_usd` | `line_total_usd` = line total in local currency x the rate of the order date |
| `fct_sales` | the new column `item_price_usd` = unit price x the same rate |

`item_price_usd` was added to the `fct_sales` contract (type double) with a `non_negative` test, so rebuild the table once (a new column needs a full refresh):
```
dbt run -s fct_sales --full-refresh
dbt test
```
The unit test `test_usd_conversion` (item 7) still checks the conversion after the change, so it shows that the macro gives the same results as the old inline code.

To see the SQL the macro makes:
```
dbt compile -s int_order_lines_usd
```
Change the rounding in one place (the macro) and both models follow.

## 10. Documentation and dbt docs

Every model, seed, snapshot and macro has a description, and so does every column of every model:

| File | Documents |
| --- | --- |
| `models/staging/_sources.yml` | the source `raw` and its 10 tables |
| `models/staging/_staging.yml` | 7 staging models and all their columns |
| `models/intermediate/_intermediate.yml` | 2 intermediate models and all their columns (and the unit test) |
| `models/marts/_marts.yml` | 3 dimensions, `dim_store_history`, `fct_sales` and `fct_daily_sales`, all columns |
| `seeds/_seeds.yml` | the two mapping seeds |
| `snapshots/_snapshots.yml` | `store_snapshot` |
| `macros/_macros.yml` | the macro `to_usd` |

The same column name has the same description in every model, so the docs say the same thing everywhere.

Generate and open the docs:
```
dbt docs generate
dbt docs serve              # opens http://localhost:8080 (use --port 8081 if it is busy)
```
In the browser: click a model to see its description, columns, tests and SQL. The blue **lineage graph** button (bottom right) draws `source -> stg_ -> int_ -> dim_/fct_` and shows the seeds and the snapshot.

Check that nothing is undocumented (after `dbt docs generate`):
```
python -c "
import json
m = json.load(open('target/manifest.json'))
for n in m['nodes'].values():
    if n['resource_type'] in ('model', 'seed', 'snapshot'):
        no_desc = [c for c, v in n['columns'].items() if not v.get('description')]
        print(n['name'], '| model description:', 'yes' if n['description'] else 'NO', '| columns without description:', len(no_desc))
"
```
Every line should say `yes` and `0`.
